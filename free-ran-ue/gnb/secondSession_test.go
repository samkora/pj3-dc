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
	log := logger.NewGnbLogger(0, "", false)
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
