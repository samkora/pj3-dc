package gnb

import (
	"bytes"
	"encoding/hex"
	"net"
	"testing"
	"time"

	"github.com/free-ran-ue/free-ran-ue/v2/logger"
)

func TestSecondSessionDownlinkAndRelease(t *testing.T) {
	loopback := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	listen := func() *net.UDPConn {
		t.Helper()
		server, err := net.ListenUDP("udp4", loopback)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = server.Close() })
		return server
	}
	primary, secondary, ue := listen(), listen(), listen()
	g := &Gnb{teidGenerator: NewTeidGenerator()}
	log := logger.NewGnbLogger("error", "", false)
	g.GnbLogger = &log
	imsi := "imsi-208930000000001"
	ulTeid := []byte{0, 0, 0, 7}
	session, err := g.newSecondSession(imsi, ulTeid, secondary)
	if err != nil {
		t.Fatal(err)
	}

	ueAddr := ue.LocalAddr().(*net.UDPAddr)
	g.bindSecondPeer(primary, ueAddr, imsi)
	if session.peer != nil {
		t.Fatal("second session accepted a peer on the primary listener")
	}
	g.bindSecondPeer(secondary, ueAddr, imsi)
	key := secondDataPeer{secondary, ueAddr.AddrPort()}
	if peer, ok := g.secondPeers.Load(key); !ok || peer != session {
		t.Fatal("secondary uplink endpoint was not registered")
	}

	payload := []byte{0x45, 0, 0, 20}
	packet := append([]byte{0x30, 0xff, 0, 4}, session.dlTeid...)
	packet = append(packet, payload...)
	forwardPacketToUe(packet, primary, &g.dlTeidToUe, &log)
	if err := ue.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 32)
	n, source, err := ue.ReadFromUDP(buf)
	if err != nil {
		t.Fatal(err)
	}
	if source.String() != secondary.LocalAddr().String() || !bytes.Equal(buf[:n], payload) {
		t.Fatalf("downlink was delivered from %s with %x", source, buf[:n])
	}

	g.removeSecondSession(session)
	if _, ok := g.dlTeidToUe.Load(hex.EncodeToString(session.dlTeid)); ok {
		t.Fatal("released downlink TEID is still registered")
	}
	if _, ok := g.secondPeers.Load(key); ok {
		t.Fatal("released uplink endpoint is still registered")
	}
	next, err := g.newSecondSession(imsi, ulTeid, secondary)
	if err != nil {
		t.Fatal(err)
	}
	g.removeSecondSession(next)
}

func TestParseGtpPacketWithSessionContainer(t *testing.T) {
	packet := []byte{
		0x34, 0xff, 0, 12, 0, 0, 0, 2, // mandatory header
		0, 0, 0, 0x85, // optional fields point to the session container
		1, 0, 1, 0, // one four-octet extension, no next extension
		0x45, 0, 0, 20, // payload
	}
	teid, payload, err := parseGtpPacket(packet)
	if err != nil || teid != "00000002" || !bytes.Equal(payload, packet[16:]) {
		t.Fatalf("decoded TEID %q, payload %x, error %v", teid, payload, err)
	}
	if _, _, err := parseGtpPacket(packet[:15]); err == nil {
		t.Fatal("truncated GTP-U packet was accepted")
	}
}
