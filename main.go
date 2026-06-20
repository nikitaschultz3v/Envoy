package main

import (
	"fmt"
	"sync"
	"time"
)

// Host represents an upstream endpoint.
type Host struct {
	Address string
}

// Connection represents an HTTP/2 connection to a host.
type Connection struct {
	ID            int
	Host          Host
	ActiveStreams int
	IsDraining    bool
	IsClosed      bool
	mu            sync.Mutex
}

// ConnectionPool manages active connections to hosts.
type ConnectionPool struct {
	mu          sync.Mutex
	connections []*Connection
	nextConnID  int
}

// NewConnectionPool creates a new ConnectionPool.
func NewConnectionPool() *ConnectionPool {
	return &ConnectionPool{
		connections: make([]*Connection, 0),
	}
}

// GetOrCreateConnection gets an active, non-draining connection to the host, or creates one.
func (p *ConnectionPool) GetOrCreateConnection(host Host) *Connection {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Find an existing active connection to the host that is not draining
	for _, conn := range p.connections {
		conn.mu.Lock()
		if conn.Host.Address == host.Address && !conn.IsDraining && !conn.IsClosed {
			conn.mu.Unlock()
			return conn
		}
		conn.mu.Unlock()
	}

	// Create a new connection
	p.nextConnID++
	conn := &Connection{
		ID:   p.nextConnID,
		Host: host,
	}
	p.connections = append(p.connections, conn)
	fmt.Printf("[Pool] Created connection %d to %s\n", conn.ID, host.Address)
	return conn
}

// UpdateHosts updates the active host set and drains/closes connections to removed hosts.
func (p *ConnectionPool) UpdateHosts(activeHosts []Host) {
	p.mu.Lock()
	defer p.mu.Unlock()

	activeMap := make(map[string]bool)
	for _, h := range activeHosts {
		activeMap[h.Address] = true
	}

	fmt.Println("[Pool] Updating host set...")
	for _, conn := range p.connections {
		conn.mu.Lock()
		if conn.IsClosed {
			conn.mu.Unlock()
			continue
		}

		// If the host is no longer in the active host set
		if !activeMap[conn.Host.Address] {
			if !conn.IsDraining {
				conn.IsDraining = true
				fmt.Printf("[Pool] Host %s removed. Initiating drain on connection %d\n", conn.Host.Address, conn.ID)
				
				if conn.ActiveStreams == 0 {
					// Idle connection: close immediately
					conn.IsClosed = true
					fmt.Printf("[Pool] Connection %d is idle. Closed immediately.\n", conn.ID)
				} else {
					// Active connection: start graceful drain timeout
					go func(c *Connection) {
						// Simulate drain timeout of 2 seconds
						time.Sleep(2 * time.Second)
						c.mu.Lock()
						if !c.IsClosed {
							c.IsClosed = true
							fmt.Printf("[Pool] Connection %d drain timeout reached. Closed with %d active streams.\n", c.ID, c.ActiveStreams)
						}
						c.mu.Unlock()
					}(conn)
				}
			}
		}
		conn.mu.Unlock()
	}
}

// StartStream simulates starting a request/stream on a connection.
func (c *Connection) StartStream() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.IsDraining || c.IsClosed {
		return false
	}
	c.ActiveStreams++
	fmt.Printf("[Conn %d] Started stream. Active streams: %d\n", c.ID, c.ActiveStreams)
	return true
}

// EndStream simulates completing a request/stream on a connection.
func (c *Connection) EndStream() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ActiveStreams > 0 {
		c.ActiveStreams--
		fmt.Printf("[Conn %d] Ended stream. Active streams: %d\n", c.ID, c.ActiveStreams)
		if c.IsDraining && c.ActiveStreams == 0 && !c.IsClosed {
			c.IsClosed = true
			fmt.Printf("[Conn %d] All streams completed during drain. Closed connection.\n", c.ID)
		}
	}
}

func main() {
	pool := NewConnectionPool()

	hostA := Host{Address: "192.168.1.1"}
	hostB := Host{Address: "192.168.1.2"}

	// 1. Establish connections and start streams
	connA := pool.GetOrCreateConnection(hostA)
	connB := pool.GetOrCreateConnection(hostB)

	connA.StartStream()
	connA.StartStream() // 2 active streams on A
	connB.StartStream() // 1 active stream on B

	// 2. Update hosts: remove hostA, keep hostB, add hostC
	hostC := Host{Address: "192.168.1.3"}
	pool.UpdateHosts([]Host{hostB, hostC})

	// 3. Try to get connection to hostA (should create a new one if hostA is added back, or fail/not use the draining one)
	// New requests to hostA should not use the draining connection
	connA2 := pool.GetOrCreateConnection(hostA)
	if connA2.ID == connA.ID {
		fmt.Println("ERROR: Reused draining connection!")
	} else {
		fmt.Printf("Success: Created new connection %d for hostA instead of reusing draining connection %d\n", connA2.ID, connA.ID)
	}

	// 4. Complete streams on draining connection A
	time.Sleep(500 * time.Millisecond)
	connA.EndStream()
	connA.EndStream() // Should close connection A

	// Wait to see if drain timeout closes it if it wasn't closed (it should be closed already)
	time.Sleep(2 * time.Second)
}
