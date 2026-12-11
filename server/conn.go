package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	protocol2 "github.com/sandertv/gophertunnel/minecraft/protocol"
	"github.com/sandertv/gophertunnel/minecraft/protocol/login"
	"io"
	"log/slog"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	_ "embed"
	"github.com/cooldogedev/spectrum/internal"
	"github.com/cooldogedev/spectrum/protocol"
	packet2 "github.com/cooldogedev/spectrum/server/packet"
	"github.com/google/uuid"
	"github.com/klauspost/compress/snappy"
	"github.com/sandertv/gophertunnel/minecraft"
	"github.com/sandertv/gophertunnel/minecraft/protocol/packet"
)

const (
	flagPacketCompressed      = 0x01
	flagPacketDecodeNotNeeded = 0x02

	compressionThreshold = 256
)

// Conn represents a connection to a server, managing packet reading and writing
// over an underlying io.ReadWriteCloser.
type Conn struct {
	cancelFunc context.CancelCauseFunc
	ctx        context.Context

	conn   io.ReadWriteCloser
	client *minecraft.Conn
	logger *slog.Logger

	reader   *protocol.Reader
	writer   *protocol.Writer
	writerMu sync.Mutex

	runtimeID uint64
	uniqueID  int64

	syncProtocol bool
	token        string

	gameData minecraft.GameData
	shieldID int32
	// voxelShapes holds the voxel shapes sent before StartGame, so that they can be passed on with the game data.
	voxelShapes protocol2.VoxelShapes

	protocol minecraft.Protocol
	pool     packet.Pool

	deferredPackets []any
	expectedIds     atomic.Value
	header          *packet.Header

	connected chan struct{}
	once      sync.Once

	ready atomic.Bool

	connectOptions ConnectOptions
}

type ConnectOptions struct {
	InitialServer bool
	Args          []string
}

// NewConn creates a new Conn instance using the provided io.ReadWriteCloser.
// It is used for reading and writing packets to the underlying connection.
func NewConn(conn io.ReadWriteCloser, client *minecraft.Conn, logger *slog.Logger, syncProtocol bool, token string, opt ConnectOptions) *Conn {
	var proto minecraft.Protocol
	if syncProtocol {
		proto = client.Proto()
	} else {
		proto = minecraft.DefaultProtocol
	}

	c := &Conn{
		conn:   conn,
		client: client,
		logger: logger,

		reader: protocol.NewReader(conn),
		writer: protocol.NewWriter(conn),

		syncProtocol: syncProtocol,
		token:        token,

		protocol: proto,
		pool:     proto.Packets(false),
		header:   &packet.Header{},

		connected: make(chan struct{}),

		connectOptions: opt,
	}
	c.ctx, c.cancelFunc = context.WithCancelCause(client.Context())
	go func() {
	read:
		for {
			select {
			case <-c.ctx.Done():
				break read
			case <-c.connected:
				break read
			default:
				payload, err := c.read()
				if err != nil {
					c.CloseWithError(fmt.Errorf("failed to read connection sequence packet: %w", err))
					c.logger.Error("failed to read connection sequence packet", "err", err)
					break read
				}

				pks, ok := payload.([]packet.Packet)
				if !ok {
					c.deferPacket(payload)
					continue
				}

				for _, pk := range pks {
					if err := c.handlePacket(pk); err != nil {
						c.CloseWithError(fmt.Errorf("failed to handle connection sequence packet: %w", err))
						c.logger.Error("failed to handle connection sequence packet", "err", err)
						break read
					}
				}
			}
		}
	}()
	return c
}

// ReadPacket reads the next available packet from the connection. If there are deferred packets, it will return
// one of those first. This method should not be called concurrently from multiple goroutines.
func (c *Conn) ReadPacket() (any, error) {
	if len(c.deferredPackets) > 0 {
		pk := c.deferredPackets[0]
		c.deferredPackets[0] = nil
		c.deferredPackets = c.deferredPackets[1:]
		return pk, nil
	}
	return c.read()
}

// WritePacket encodes and writes the provided packet to the underlying connection.
func (c *Conn) WritePacket(pk packet.Packet) error {
	return c.WritePackets([]packet.Packet{pk})
}

// WritePackets encodes and writes multiple packets to the underlying connection.
func (c *Conn) WritePackets(packets []packet.Packet) error {
	if len(packets) == 0 {
		return nil
	}

	c.writerMu.Lock()
	defer c.writerMu.Unlock()

	buf := internal.BufferPool.Get().(*bytes.Buffer)
	defer func() {
		buf.Reset()
		internal.BufferPool.Put(buf)
	}()

	if err := protocol2.WriteVaruint32(buf, uint32(len(packets))); err != nil {
		return err
	}

	buf2 := internal.BufferPool.Get().(*bytes.Buffer)
	defer func() {
		buf2.Reset()
		internal.BufferPool.Put(buf2)
	}()

	for _, pk := range packets {
		c.header.PacketID = pk.ID()
		if err := c.header.Write(buf2); err != nil {
			return err
		}
		pk.Marshal(c.protocol.NewWriter(buf2, c.shieldID))
		if err := protocol2.WriteVaruint32(buf, uint32(buf2.Len())); err != nil {
			return err
		}
		if _, err := buf.Write(buf2.Bytes()); err != nil {
			return err
		}
		buf2.Reset()
	}

	flags := byte(0)
	decompressed := buf.Bytes()
	if len(decompressed) > compressionThreshold {
		flags |= flagPacketCompressed
		return c.writer.Write([]byte{flags}, snappy.Encode(nil, decompressed))
	}
	return c.writer.Write([]byte{flags}, decompressed)
}

// Write writes provided byte slice to the underlying connection.
func (c *Conn) Write(p []byte) error {
	c.writerMu.Lock()
	defer c.writerMu.Unlock()
	flags := byte(0)
	if len(p) > compressionThreshold {
		flags |= flagPacketCompressed
		return c.writer.Write([]byte{flags}, snappy.Encode(nil, p))
	}
	return c.writer.Write([]byte{flags}, p)
}

// Connect initiates the connection sequence with a default timeout of 1 minute.
func (c *Conn) Connect() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return c.ConnectContext(ctx)
}

// ConnectTimeout initiates the connection sequence with the specified timeout duration.
func (c *Conn) ConnectTimeout(duration time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()
	return c.ConnectContext(ctx)
}

// ConnectContext initiates the connection sequence using the provided context for cancellation.
func (c *Conn) ConnectContext(ctx context.Context) error {
	c.expect(packet2.IDConnectionResponse)
	if err := c.sendConnectionRequest(); err != nil {
		return err
	}

	select {
	case <-c.ctx.Done():
		return net.ErrClosed
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-c.connected:
		return nil
	}
}

// Conn returns the underlying connection.
// Direct access to the underlying connection through this method is
// strongly discouraged due to the potential for unpredictable behavior.
// Use this method only when absolutely necessary.
func (c *Conn) Conn() io.ReadWriteCloser {
	return c.conn
}

// GameData returns the game data set for the connection by the StartGame packet.
func (c *Conn) GameData() minecraft.GameData {
	return c.gameData
}

// ShieldID returns the shield id set for the connection by the StartGame packet.
func (c *Conn) ShieldID() int32 {
	return c.shieldID
}

// Context returns the connection's context. The context is canceled when the connection is closed,
// allowing for cancellation of operations that are tied to the lifecycle of the connection.
func (c *Conn) Context() context.Context {
	return c.ctx
}

// Close closes the underlying connection.
func (c *Conn) Close() error {
	c.CloseWithError(errors.New("closed by application"))
	return nil
}

// CloseWithError closes the underlying connection.
func (c *Conn) CloseWithError(err error) {
	c.once.Do(func() {
		c.cancelFunc(err)
		_ = c.conn.Close()
	})
}

// read reads packets from the connection, handling decompression and decoding as necessary.
// Packets are prefixed with a special byte (packetDecodeNeeded or packetDecodeNotNeeded) indicating
// the decoding necessity. If decode is false and the packet does not require decoding,
// it returns the raw decompressed payload.
func (c *Conn) read() (any, error) {
	select {
	case <-c.ctx.Done():
		return nil, net.ErrClosed
	default:
	}

	payload, err := c.reader.ReadPacket()
	if err != nil {
		return nil, err
	}

	flags := payload[0]

	var batchBuf *bytes.Buffer

	if flags&flagPacketCompressed != 0 {
		decompressed, err := snappy.Decode(nil, payload[1:])
		if err != nil {
			return nil, err
		}
		batchBuf = bytes.NewBuffer(decompressed)
	} else {
		batchBuf = bytes.NewBuffer(payload[1:])
	}

	decodeNotNeeded := flags&flagPacketDecodeNotNeeded != 0

	var packetsLen uint32
	if err := protocol2.Varuint32(batchBuf, &packetsLen); err != nil {
		return nil, err
	}

	var pks []packet.Packet
	var encodedPks [][]byte

	if decodeNotNeeded {
		encodedPks = make([][]byte, 0, packetsLen)
	} else {
		pks = make([]packet.Packet, 0, packetsLen)
	}

	hdr := &packet.Header{}
	for i := uint32(0); i < packetsLen; i++ {
		var l uint32
		if err := protocol2.Varuint32(batchBuf, &l); err != nil {
			return nil, err
		}

		next := batchBuf.Next(int(l))

		if decodeNotNeeded {
			encodedPks = append(encodedPks, append([]byte(nil), next...))
			continue
		}

		buf := bytes.NewBuffer(next)

		if err := hdr.Read(buf); err != nil {
			return nil, err
		}
		pid := hdr.PacketID

		if err := func() (err2 error) {
			defer func() {
				if r := recover(); r != nil {
					err2 = fmt.Errorf("panic while decoding packet %v: %v", pid, r)
				}
			}()
			factory, ok := c.pool[pid]
			if !ok {
				return fmt.Errorf("unknown packet ID %v", pid)
			}
			pk := factory()
			pk.(packet.Packet).Marshal(c.protocol.NewReader(buf, c.shieldID, false))
			pks = append(pks, pk)
			return nil
		}(); err != nil {
			return nil, err
		}
	}

	if decodeNotNeeded {
		return encodedPks, nil
	}
	return pks, nil
}

// deferPacket defers a packet to be returned later in ReadPacket().
func (c *Conn) deferPacket(pk any) {
	c.deferredPackets = append(c.deferredPackets, pk)
}

// expect stores packet IDs that will be read and handled before finalizing the connection sequence.
func (c *Conn) expect(ids ...uint32) {
	c.expectedIds.Store(ids)
}

func sanitizeClientData(cData login.ClientData) login.ClientData {
	cData.SkinGeometry = base64.StdEncoding.EncodeToString([]byte("{}"))
	cData.SkinAnimationData = ""
	cData.CapeData = ""
	cData.CapeID = ""
	cData.CapeImageHeight = 0
	cData.CapeImageWidth = 0

	var skinResourcePatch struct {
		Geometry struct {
			Default string `json:"default"`
		} `json:"geometry"`
	}

	skinResourcePatchBytes, err := base64.StdEncoding.DecodeString(cData.SkinResourcePatch)
	if err == nil {
		_ = json.Unmarshal(skinResourcePatchBytes, &skinResourcePatch)
	}

	encodedSkinResourcePatch, _ := json.Marshal(skinResourcePatch)
	cData.SkinResourcePatch = base64.StdEncoding.EncodeToString(encodedSkinResourcePatch)

	cData.PersonaSkin = false
	cData.AnimatedImageData = []login.SkinAnimation{}
	cData.PersonaPieces = []login.PersonaPiece{}
	cData.SkinID = uuid.New().String()

	parsedSkinData, parsedSkinDataErr := base64.StdEncoding.DecodeString(cData.SkinData)
	if !((cData.SkinImageHeight == 128 && cData.SkinImageWidth == 128) ||
		(cData.SkinImageHeight == 64 && cData.SkinImageWidth == 64)) ||
		parsedSkinDataErr != nil ||
		cData.SkinImageHeight*cData.SkinImageWidth*4 != len(parsedSkinData) ||
		(skinResourcePatch.Geometry.Default != "geometry.humanoid.custom" && skinResourcePatch.Geometry.Default != "geometry.humanoid.customSlim") {
		cData.SkinImageHeight = 64
		cData.SkinImageWidth = 64
		cData.SkinData = blankSkinBase64
		skinResourcePatch.Geometry.Default = "geometry.humanoid.custom"
		encodedSkinResourcePatch, _ := json.Marshal(skinResourcePatch)
		cData.SkinResourcePatch = base64.StdEncoding.EncodeToString(encodedSkinResourcePatch)
	}

	return cData
}

var (
	blankSkinBase64 string
)

func generateBlankSkinBase64() string {
	skin := make([]byte, 64*64*4)
	x, y := 12, 12
	i := (y*64 + x) * 4
	skin[i+0] = 255
	skin[i+1] = 255
	skin[i+2] = 255
	skin[i+3] = 255
	return base64.StdEncoding.EncodeToString(skin)
}

func init() {
	blankSkinBase64 = generateBlankSkinBase64()
}

// sendConnectionRequest initiates the connection sequence by sending a ConnectionRequest packet to the underlying connection.
func (c *Conn) sendConnectionRequest() error {
	cData := sanitizeClientData(c.client.ClientData())
	clientData, err := json.Marshal(cData)
	if err != nil {
		return err
	}

	identityData, err := json.Marshal(c.client.IdentityData())
	if err != nil {
		return err
	}

	err = c.WritePacket(&packet2.ConnectionRequest{
		Addr:              clientAddrString(c.client.RemoteAddr()),
		Token:             c.token,
		ClientData:        clientData,
		IdentityData:      identityData,
		InitialConnection: c.connectOptions.InitialServer,
		ClientProtocol:    c.client.Proto().ID(),
		Args:              c.connectOptions.Args,
	})
	if err != nil {
		return err
	}
	c.logger.Debug("sent connection_request, expecting connection_response")
	return nil
}

// handlePacket handles an expected packet that was received before the connection sequence finalization.
func (c *Conn) handlePacket(p packet.Packet) (err error) {
	var pks []packet.Packet
	if c.syncProtocol {
		pks = c.protocol.ConvertToLatest(p, c.client)
	} else {
		pks = []packet.Packet{p}
	}

	for _, pk := range pks {
		if shapes, ok := pk.(*packet.VoxelShapes); ok {
			// The voxel shapes precede StartGame and are passed on to the client through the game data, which
			// sends them before its own StartGame.
			c.voxelShapes = protocol2.VoxelShapes{Shapes: shapes.Shapes, NameMap: shapes.NameMap, CustomShapeCount: shapes.CustomShapeCount}
			continue
		}
		if !slices.Contains(c.expectedIds.Load().([]uint32), pk.ID()) {
			c.deferPacket(pk)
			continue
		}

		switch pk := pk.(type) {
		case *packet2.ConnectionResponse:
			err = c.handleConnectionResponse(pk)
		case *packet.StartGame:
			err = c.handleStartGame(pk)
		case *packet.ItemRegistry:
			err = c.handleItemRegistry(pk)
		case *packet.ChunkRadiusUpdated:
			err = c.handleChunkRadiusUpdated(pk)
		case *packet.PlayStatus:
			err = c.handlePlayStatus(pk)
		default:
			c.deferPacket(pk)
		}

		if err != nil {
			return err
		}
	}
	return nil
}

// handleConnectionResponse handles the ConnectionResponse packet.
func (c *Conn) handleConnectionResponse(pk *packet2.ConnectionResponse) error {
	c.expect(packet.IDStartGame)
	c.runtimeID = pk.RuntimeID
	c.uniqueID = pk.UniqueID
	c.logger.Debug("received connection_response, expecting start_game")
	return nil
}

// handleStartGame handles the StartGame packet.
func (c *Conn) handleStartGame(pk *packet.StartGame) error {
	c.expect(packet.IDItemRegistry)
	c.gameData = minecraft.GameData{
		Difficulty:                   pk.Difficulty,
		WorldName:                    pk.WorldName,
		WorldSeed:                    pk.WorldSeed,
		EntityUniqueID:               c.uniqueID,
		EntityRuntimeID:              c.runtimeID,
		PlayerGameMode:               pk.PlayerGameMode,
		BaseGameVersion:              pk.BaseGameVersion,
		PlayerPosition:               pk.PlayerPosition,
		Pitch:                        pk.Pitch,
		Yaw:                          pk.Yaw,
		Dimension:                    pk.Dimension,
		WorldSpawn:                   pk.WorldSpawn,
		EditorWorldType:              pk.EditorWorldType,
		CreatedInEditor:              pk.CreatedInEditor,
		ExportedFromEditor:           pk.ExportedFromEditor,
		PersonaDisabled:              pk.PersonaDisabled,
		CustomSkinsDisabled:          pk.CustomSkinsDisabled,
		GameRules:                    pk.GameRules,
		Time:                         pk.Time,
		ServerBlockStateChecksum:     pk.ServerBlockStateChecksum,
		CustomBlocks:                 pk.Blocks,
		PlayerMovementSettings:       pk.PlayerMovementSettings,
		WorldGameMode:                pk.WorldGameMode,
		Hardcore:                     pk.Hardcore,
		ServerAuthoritativeInventory: pk.ServerAuthoritativeInventory,
		PlayerPermissions:            pk.PlayerPermissions,
		ChatRestrictionLevel:         pk.ChatRestrictionLevel,
		DisablePlayerInteractions:    pk.DisablePlayerInteractions,
		ClientSideGeneration:         pk.ClientSideGeneration,
		Experiments:                  pk.Experiments,
		UseBlockNetworkIDHashes:      pk.UseBlockNetworkIDHashes,
		VoxelShapes:                  c.voxelShapes,
	}
	c.logger.Debug("received start_game, expecting item_registry")
	return nil
}

// handleItemRegistry handles the ItemRegistry packet.
func (c *Conn) handleItemRegistry(pk *packet.ItemRegistry) error {
	c.deferPacket(pk)
	c.expect(packet.IDChunkRadiusUpdated)
	c.gameData.Items = pk.Items
	for _, item := range pk.Items {
		if item.Name == "minecraft:shield" {
			c.shieldID = int32(item.RuntimeID)
		}
	}

	if err := c.WritePacket(&packet.RequestChunkRadius{ChunkRadius: 16}); err != nil {
		return err
	}
	c.logger.Debug("received item_registry, expecting chunk_radius_updated")
	return nil
}

// handleChunkRadiusUpdated handles the first ChunkRadiusUpdated packet, which updates the initial chunk
// radius of the connection.
func (c *Conn) handleChunkRadiusUpdated(pk *packet.ChunkRadiusUpdated) error {
	c.deferPacket(pk)
	c.expect(packet.IDPlayStatus)
	c.gameData.ChunkRadius = pk.ChunkRadius
	c.logger.Debug("received chunk_radius_updated, expecting play_status")
	return nil
}

// handlePlayStatus handles the first PlayStatus packet. It is the final packet in the connection sequence,
// it responds to the server with a packet.SetLocalPlayerAsInitialised to finalize the connection sequence and spawn the player.
func (c *Conn) handlePlayStatus(pk *packet.PlayStatus) error {
	c.deferPacket(pk)
	if !c.connectOptions.InitialServer || c.ready.Load() {
		if err := c.SendSetLocalPlayerAsInitialized(); err != nil {
			return err
		}
	}
	close(c.connected)
	c.logger.Debug("received play_status, finalizing connection sequence")
	return nil
}

// SetReady ...
func (c *Conn) SetReady() {
	if !c.ready.CompareAndSwap(false, true) {
		return
	}
	if c.connectOptions.InitialServer {
		if err := c.SendSetLocalPlayerAsInitialized(); err != nil {
			c.logger.Error("failed to send SetLocalPlayerAsInitialized", "err", err)
		}
	}
}

// SendSetLocalPlayerAsInitialized sends a SetLocalPlayerAsInitialized packet to the server.
func (c *Conn) SendSetLocalPlayerAsInitialized() error {
	return c.WritePacket(&packet.SetLocalPlayerAsInitialised{EntityRuntimeID: c.runtimeID})
}
