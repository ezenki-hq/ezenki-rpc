// Package tcp implements Ezenki framing over established TCP, Unix-domain
// stream, or compatible TLS connections. New adopts its net.Conn; callers
// must not use or close that connection separately. Connection establishment,
// listeners, and TLS setup remain application responsibilities.
package tcp
