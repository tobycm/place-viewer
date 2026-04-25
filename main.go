package main

import (
	"context"
	"image/color"
	"log"
	"sync"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/hajimehoshi/ebiten/v2"
)

const (
	// The dimensions of our canvas. This should match the expected image size.
	screenWidth     = 2560
	screenHeight    = 1440
	pixelRecordSize = 11 // Each pixel update is 11 bytes
	// The WebSocket server address to connect to.
	wsAddress = "ws://34.162.179.28:8001/ws"
)

// pixelData is the same structure as your sender's pixelJob.
// It holds the information for a single pixel to be drawn.
type pixelData struct {
	x, y    int
	r, g, b uint8
}

// Game implements ebiten.Game interface. It holds the state for our viewer.
type Game struct {
	// The off-screen canvas where we'll draw the pixels we receive.
	canvas *ebiten.Image
	// The channel through which the WebSocket listener sends us new pixels.
	pixelChan <-chan pixelData
	// A mutex to protect concurrent access to the canvas image.
	mutex sync.Mutex
}

// Update proceeds the game state. It's called every tick (1/60s).
// Our update logic consists of checking for and processing new pixels.
func (g *Game) Update() error {
	// Drain the channel on each update. This processes all pixels that have
	// arrived since the last frame without blocking.
	for {
		select {
		case p, ok := <-g.pixelChan:
			if !ok {
				// Channel is closed, do nothing.
				return nil
			}
			// Lock the mutex before modifying the canvas image.
			g.mutex.Lock()
			g.canvas.Set(p.x, p.y, color.RGBA{p.r, p.g, p.b, 255})
			g.mutex.Unlock()
		default:
			// The channel is empty, so we are done for this frame.
			return nil
		}
	}
}

// Draw draws the game screen. It's called every frame.
func (g *Game) Draw(screen *ebiten.Image) {
	// Lock the mutex to ensure we don't read the canvas while it's being written to.
	g.mutex.Lock()
	defer g.mutex.Unlock()

	// Draw our off-screen canvas onto the main screen.
	screen.DrawImage(g.canvas, nil)
}

// Layout takes the outside size (e.g., window size) and returns the logical screen size.
func (g *Game) Layout(outsideWidth, outsideHeight int) (int, int) {
	return screenWidth, screenHeight
}

// startWebSocketListener connects to the WebSocket and pipes pixel data into a channel.
func startWebSocketListener(ctx context.Context, pixelChan chan<- pixelData) {
	conn, _, _, err := ws.Dial(ctx, wsAddress)
	if err != nil {
		log.Printf("!!! WebSocket dial error: %v", err)
		return
	}
	log.Println("✅ WebSocket connection established.")

	// This goroutine will close the connection when the context is done.
	go func() {
		<-ctx.Done()
		log.Println("Context cancelled, closing WebSocket connection.")
		conn.Close()
	}()

	for {
		// Read an entire message from the server. This could be a batch of pixels.
		msg, _, err := wsutil.ReadServerData(conn)
		if err != nil {
			// Check if the error is due to a closed connection, which is expected on shutdown.
			select {
			case <-ctx.Done():
				log.Println("Listener stopping gracefully.")
			default:
				log.Printf("!!! Error reading from WebSocket: %v", err)
			}
			return
		}

		// The server might send a batch of pixels in one message. We must parse all of them.
		if len(msg)%pixelRecordSize != 0 {
			log.Printf("Received malformed message of size %d", len(msg))
			continue
		}

		// Iterate through the message payload in chunks of pixelRecordSize.
		for i := 0; i < len(msg); i += pixelRecordSize {
			pixelBytes := msg[i : i+pixelRecordSize]

			// Parse the data for this individual pixel.
			// 4 bytes for x, 4 bytes for y, and 3 bytes for RGB.

			x := int(pixelBytes[0]) | int(pixelBytes[1])<<8 | int(pixelBytes[2])<<16 | int(pixelBytes[3])<<24
			y := int(pixelBytes[4]) | int(pixelBytes[5])<<8 | int(pixelBytes[6])<<16 | int(pixelBytes[7])<<24
			r := pixelBytes[8]
			g := pixelBytes[9]
			b := pixelBytes[10]

			// Send the parsed pixel over the channel to be rendered.
			pixelChan <- pixelData{x: x, y: y, r: r, g: g, b: b}
		}
	}
}

func main() {
	// A buffered channel to hold pixel data. A large buffer helps absorb
	// bursts of messages from the WebSocket.
	pixelsToDraw := make(chan pixelData, 10000)

	// A context to manage the lifecycle of our listener goroutine.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // Ensure the context is cancelled when main exits.

	// Start the WebSocket listener in the background.
	go startWebSocketListener(ctx, pixelsToDraw)

	// Create the game state
	game := &Game{
		canvas:    ebiten.NewImage(screenWidth, screenHeight),
		pixelChan: pixelsToDraw,
	}
	game.canvas.Fill(color.Black) // Start with a black canvas

	ebiten.SetWindowSize(screenWidth, screenHeight)
	ebiten.SetWindowTitle("Real-Time Pixel Viewer")

	log.Println("🚀 Starting viewer application...")
	if err := ebiten.RunGame(game); err != nil {
		log.Fatal(err)
	}
}
