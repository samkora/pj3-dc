package ue

import (
	"fmt"
	"io"
	"net"

	"github.com/free-ran-ue/free-ran-ue/v2/constant"
	"github.com/free-ran-ue/util"
	"github.com/songgao/water"
)

type secondPduSession struct {
	ranPort    int
	ip         string
	tunnelName string
	conn       net.Conn
	tunnel     *water.Interface
}

func (u *Ue) setupSecondSession() error {
	session := &u.secondSession
	if session.ranPort == 0 {
		return nil
	}

	ranIP, ranPort, localIP := u.ranDataPlaneIp, session.ranPort, u.localDataPlaneIp
	if u.isNrdcEnabled() {
		ranIP, ranPort, localIP = u.dcRanDataPlane.ip, u.dcRanDataPlane.port, u.dcLocalDataPlaneIp
	}
	conn, err := util.UdpDialWithOptionalLocalAddress(ranIP, ranPort, localIP)
	if err != nil {
		return fmt.Errorf("dial second PDU session: %w", err)
	}
	session.conn = conn
	initial := constant.UE_DATA_PLANE_INITIAL_PACKET + " " + constant.UE_IMSI_PREFIX + u.supi + constant.UE_SECOND_SESSION_SUFFIX
	if _, err := conn.Write([]byte(initial)); err != nil {
		session.close()
		return fmt.Errorf("announce second PDU session: %w", err)
	}
	if u.ignoreSetupTunnel {
		return nil
	}

	if session.tunnelName == "" {
		session.tunnelName = u.ueTunnelDeviceName + "s2"
	}
	tunnel, err := bringUpUeTunnelDevice(session.tunnelName, session.ip)
	if err != nil {
		session.close()
		return err
	}
	session.tunnel = tunnel
	go u.forwardSecondSession(conn, tunnel)
	go u.forwardSecondSession(tunnel, conn)
	u.TunLog.Infof("PDU session %d tunnel %s via %s", constant.SECOND_PDU_SESSION_ID, session.tunnelName, conn.RemoteAddr())
	return nil
}

func (u *Ue) forwardSecondSession(dst io.Writer, src io.Reader) {
	buf := make([]byte, 65535)
	for {
		n, err := src.Read(buf)
		if err != nil {
			return
		}
		if n == 0 || buf[0]>>4 != 4 {
			continue
		}
		if _, err := dst.Write(buf[:n]); err != nil {
			u.TunLog.Debugf("Second PDU session write failed: %v", err)
			return
		}
	}
}

func (s *secondPduSession) close() {
	if s.conn != nil {
		_ = s.conn.Close()
	}
	if s.tunnel != nil {
		_ = s.tunnel.Close()
	}
}

func (u *Ue) closeDataPlaneConnections() {
	if u.ranDataPlaneConn != nil {
		_ = u.ranDataPlaneConn.Close()
	}
	if u.dcRanDataPlaneConn != nil {
		_ = u.dcRanDataPlaneConn.Close()
	}
}
