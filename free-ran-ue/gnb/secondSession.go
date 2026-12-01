package gnb

import (
	"encoding/hex"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/free5gc/ngap/ie"
)

type secondDataPeer struct {
	server  *net.UDPConn
	address netip.AddrPort
}

type secondDataSession struct {
	imsi   string
	ulTeid []byte
	dlTeid []byte
	server *net.UDPConn

	mu     sync.Mutex
	active bool
	peer   *net.UDPAddr
}

func (g *Gnb) newSecondSession(imsi string, ulTeid []byte, server *net.UDPConn) (*secondDataSession, error) {
	if server == nil {
		return nil, fmt.Errorf("second PDU session listener is unavailable")
	}
	dlTeid := g.teidGenerator.AllocateTeid()
	if len(dlTeid) == 0 {
		return nil, fmt.Errorf("no available downlink TEID")
	}
	session := &secondDataSession{imsi: imsi, ulTeid: ulTeid, dlTeid: dlTeid, server: server, active: true}
	if _, exists := g.secondSessions.LoadOrStore(imsi, session); exists {
		g.teidGenerator.ReleaseTeid(dlTeid)
		return nil, fmt.Errorf("second PDU session already exists for %s", imsi)
	}
	g.dlTeidToUe.Store(hex.EncodeToString(dlTeid), session)
	return session, nil
}

func (g *Gnb) removeSecondSession(session *secondDataSession) {
	session.mu.Lock()
	defer session.mu.Unlock()
	session.active = false
	if session.peer != nil {
		g.secondPeers.CompareAndDelete(secondDataPeer{session.server, session.peer.AddrPort()}, session)
	}
	g.dlTeidToUe.CompareAndDelete(hex.EncodeToString(session.dlTeid), session)
	g.secondSessions.CompareAndDelete(session.imsi, session)
	g.teidGenerator.ReleaseTeid(session.dlTeid)
}

func (g *Gnb) bindSecondPeer(server *net.UDPConn, address *net.UDPAddr, imsi string) {
	value, ok := g.secondSessions.Load(imsi)
	if !ok {
		return
	}
	session := value.(*secondDataSession)
	session.mu.Lock()
	defer session.mu.Unlock()
	if !session.active || session.server != server || session.peer != nil {
		return
	}
	if _, exists := g.secondPeers.LoadOrStore(secondDataPeer{server, address.AddrPort()}, session); exists {
		return
	}
	session.peer = address
	g.RanLog.Infof("Second PDU session for %s bound to %s on %s", imsi, address, server.LocalAddr())
}

func (s *secondDataSession) sendDownlink(payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active || s.peer == nil {
		return nil
	}
	_, err := s.server.WriteToUDP(payload, s.peer)
	return err
}

func setupRequestUplinkTeid(item ie.PDUSessionResourceSetupItemSUReq) ([]byte, error) {
	if item.PDUSessionResourceSetupRequestTransfer == nil {
		return nil, fmt.Errorf("missing setup request transfer")
	}
	var transfer ie.PDUSessionResourceSetupRequestTransfer
	if err := ie.UnmarshalBinary(*item.PDUSessionResourceSetupRequestTransfer, &transfer); err != nil {
		return nil, fmt.Errorf("decode setup request transfer: %w", err)
	}
	if transfer.ProtocolIEs != nil {
		for _, field := range transfer.ProtocolIEs.List {
			if field.ULNGUUPTNLInformation != nil {
				if tunnel, ok := field.ULNGUUPTNLInformation.Choice.(*ie.GTPTunnel); ok &&
					tunnel.GTPTEID != nil && len(tunnel.GTPTEID.Value) == 4 {
					return tunnel.GTPTEID.Value, nil
				}
			}
		}
	}
	return nil, fmt.Errorf("missing uplink GTP TEID")
}

func (g *Gnb) setupSecondPduSession(ranUe *RanUe, ulTeid []byte, ngapRaw []byte) ([]byte, error) {
	if !g.staticNrdc {
		session, err := g.newSecondSession(ranUe.GetMobileIdentityIMSI(), ulTeid, g.ranDataPlaneServer2)
		if err != nil {
			return nil, err
		}
		ranUe.secondSession = session
		return getPduSessionResourceSetupResponseTransfer(session.dlTeid, g.ranN3Ip, 1, false, ie.QosFlowPerTNLInformationItem{})
	}
	info, err := g.xnPduSessionResourceSetupRequestTransfer(ranUe.GetMobileIdentityIMSI(), ngapRaw, &ranUe.secondXnConn)
	if err != nil {
		return nil, err
	}
	// The secondary is the sole N3 endpoint for this session.
	transfer := ie.PDUSessionResourceSetupResponseTransfer{DLQosFlowPerTNLInformation: info.QosFlowPerTNLInformation}
	return ie.MarshalBinary(&transfer)
}

func (g *Gnb) setupXnSecondSession(conn net.Conn, imsi string, item ie.PDUSessionResourceSetupItemSUReq) error {
	peer, ok := conn.RemoteAddr().(*net.TCPAddr)
	if !ok || !peer.IP.Equal(net.ParseIP(g.xnInterface.xnDialIp)) {
		return fmt.Errorf("unexpected XN peer %s", conn.RemoteAddr())
	}
	ulTeid, err := setupRequestUplinkTeid(item)
	if err != nil {
		return err
	}
	session, err := g.newSecondSession(imsi, ulTeid, g.ranDataPlaneServer)
	if err != nil {
		return err
	}
	defer g.removeSecondSession(session)
	info := buildDCQosFlowPerTNLInformationItem(session.dlTeid, g.ranN3Ip)
	encoded, err := ie.MarshalBinary(&info)
	if err != nil {
		return err
	}
	response, err := NewXnPdu(imsi, encoded).Marshal()
	if err != nil {
		return err
	}
	if _, err := conn.Write(response); err != nil {
		return err
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	// A dedicated XN connection scopes the lifetime of the secondary context.
	// Closing N1 on the master closes this connection and releases the TEID.
	var unused [1]byte
	_, _ = conn.Read(unused[:])
	return nil
}
