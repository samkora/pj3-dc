package gnb

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"

	"github.com/free-ran-ue/free-ran-ue/v2/constant"
	"github.com/free-ran-ue/free-ran-ue/v2/logger"
)

type TeidGenerator struct {
	teids sync.Map
	mtx   sync.Mutex
}

func NewTeidGenerator() *TeidGenerator {
	return &TeidGenerator{
		teids: sync.Map{},
		mtx:   sync.Mutex{},
	}
}

func (t *TeidGenerator) AllocateTeid() []byte {
	t.mtx.Lock()
	defer t.mtx.Unlock()

	for i := 1; i <= 65535; i++ {
		if _, exists := t.teids.Load(int64(i)); !exists {
			t.teids.Store(int64(i), true)

			teid, err := hex.DecodeString(t.formatAsString(int64(i)))
			if err != nil {
				panic(fmt.Errorf("error decode teid: %v", err))
			}

			return []byte(teid)
		}
	}

	return []byte{}
}

func (t *TeidGenerator) ReleaseTeid(teid []byte) {
	t.mtx.Lock()
	defer t.mtx.Unlock()

	if len(teid) == 0 {
		return
	}
	value := t.deFormatFromString(hex.EncodeToString(teid))

	if _, exists := t.teids.Load(value); exists {
		t.teids.Delete(value)
	} else {
		panic(fmt.Errorf("attempting to release teid %s that is not allocated", hex.EncodeToString(teid)))
	}
}

func (t *TeidGenerator) formatAsString(teid int64) string {
	return fmt.Sprintf("%08x", teid)
}

func (t *TeidGenerator) deFormatFromString(teid string) int64 {
	teidInt, err := strconv.ParseInt(teid, 16, 64)
	if err != nil {
		panic(fmt.Errorf("error deformat teid: %v", err))
	}
	return teidInt
}

// get packet with GTP header from gtpChannel and forward to N3 connection
func forwardGtpPacketToN3Conn(ctx context.Context, n3Conn *net.UDPConn, gtpChannel chan []byte, gnbLogger *logger.GnbLogger) {
	for {
		select {
		case <-ctx.Done():
			gnbLogger.GtpLog.Debugln("Forward GTP packet to N3 connection stopped")
			return
		case packet := <-gtpChannel:
			n, err := n3Conn.Write(packet)
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					return
				}
				gnbLogger.GtpLog.Warnf("Error writing GTP packet to N3 connection: %v", err)
				continue
			}
			gnbLogger.GtpLog.Tracef("Forwarded %d bytes of GTP packet to N3 connection", n)
			gnbLogger.GtpLog.Debugln("Forwarded GTP packet to N3 connection")
		}
	}
}

// receive GTP packet from N3 connection and forward to UE according to the GTP header's TEID
func receiveGtpPacketFromN3Conn(ctx context.Context, n3Conn *net.UDPConn, ranDataPlaneServer *net.UDPConn, gnbLogger *logger.GnbLogger, dlTeidToUe *sync.Map) {
	buffer := make([]byte, 4096)
	for {
		n, err := n3Conn.Read(buffer)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// e.g. an ICMP port-unreachable surfaced on the connected
			// socket; there is no packet to process.
			gnbLogger.GtpLog.Warnf("Error reading GTP packet from N3 connection: %v", err)
			continue
		}
		if n < 8 {
			gnbLogger.GtpLog.Warnf("Short GTP packet (%d bytes) from N3 connection, dropping", n)
			continue
		}
		gnbLogger.GtpLog.Tracef("Received %d bytes of GTP packet from N3 connection: %+v", n, buffer[:n])
		gnbLogger.GtpLog.Tracef("Received %d bytes of GTP packet from N3 connection", n)

		tmp := make([]byte, n)
		copy(tmp, buffer[:n])
		forwardPacketToUe(tmp, ranDataPlaneServer, dlTeidToUe, gnbLogger)
	}
}

// format GTP packet and write to gtpChannel
func formatGtpPacketAndWriteToGtpChannel(ctx context.Context, teid []byte, packet []byte, gtpChannel chan []byte, gnbLogger *logger.GnbLogger) {
	gtpHeader := make([]byte, 12)

	gtpHeader[0] = 0x32
	gtpHeader[1] = 0xff
	binary.BigEndian.PutUint16(gtpHeader[2:], uint16(len(packet)+4))
	copy(gtpHeader[4:], teid)
	gtpHeader[8], gtpHeader[9], gtpHeader[10], gtpHeader[11] = 0x00, 0x00, 0x00, 0x00

	gtpPacket := append(gtpHeader, packet...)
	gnbLogger.GtpLog.Tracef("Formatted GTP packet: %+v", gtpPacket)

	select {
	case gtpChannel <- gtpPacket:
	case <-ctx.Done():
		return
	}
	gnbLogger.GtpLog.Tracef("Wrote %d bytes of GTP packet to gtpChannel", len(gtpPacket))
	gnbLogger.GtpLog.Debugln("Wrote GTP packet to gtpChannel")
}

// forward packet to UE according to the GTP header's TEID
func forwardPacketToUe(gtpPacket []byte, ranDataPlaneServer *net.UDPConn, dlTeidToUe *sync.Map, gnbLogger *logger.GnbLogger) {
	teid, payload, err := parseGtpPacket(gtpPacket)
	if err != nil {
		gnbLogger.GtpLog.Warnf("Error parsing GTP packet: %v", err)
		return
	}
	gnbLogger.GtpLog.Tracef("Parsed GTP packet: TEID: %s, Payload: %+v", teid, payload)

	ue, exists := dlTeidToUe.Load(teid)
	if !exists {
		gnbLogger.GtpLog.Warnf("No UE found for DL TEID: %s", teid)
		return
	}

	switch u := ue.(type) {
	case *secondDataSession:
		if err := u.sendDownlink(payload); err != nil {
			gnbLogger.GtpLog.Warnf("Error writing GTP payload to second PDU session: %v", err)
		}
	case *RanUe:
		gnbLogger.GtpLog.Debugf("Loaded UE %s for DL TEID: %s", u.GetMobileIdentityIMSI(), teid)
		dataPlaneAddress := u.GetDataPlaneAddress()
		if dataPlaneAddress == nil {
			gnbLogger.GtpLog.Warnf("RAN UE %s data plane address not set yet, dropping packet", u.GetMobileIdentityIMSI())
			return
		}
		n, err := ranDataPlaneServer.WriteToUDP(payload, dataPlaneAddress)
		if err != nil {
			gnbLogger.GtpLog.Warnf("Error writing GTP packet to RAN UE: %v", err)
			return
		}
		gnbLogger.GtpLog.Tracef("Forwarded %d bytes of GTP packet to RAN UE", n)
		gnbLogger.GtpLog.Debugln("Forwarded GTP packet to RAN UE")
	case *XnUe:
		gnbLogger.GtpLog.Debugf("Loaded UE %s for DL TEID: %s", u.GetIMSI(), teid)
		dataPlaneAddress := u.GetDataPlaneAddress()
		if dataPlaneAddress == nil {
			gnbLogger.GtpLog.Warnf("XN UE %s data plane address not set yet, dropping packet", u.GetIMSI())
			return
		}
		n, err := ranDataPlaneServer.WriteToUDP(payload, dataPlaneAddress)
		if err != nil {
			gnbLogger.GtpLog.Warnf("Error writing GTP packet to XN UE: %v", err)
			return
		}
		gnbLogger.GtpLog.Tracef("Forwarded %d bytes of GTP packet to XN UE", n)
		gnbLogger.GtpLog.Debugln("Forwarded GTP packet to XN UE")
	}
}

// parseGtpPacket returns the downlink TEID and payload of a GTP-U G-PDU.
func parseGtpPacket(packet []byte) (string, []byte, error) {
	const basicLength = 8
	if len(packet) < basicLength || packet[0]>>5 != 1 || packet[1] != 0xff {
		return "", nil, fmt.Errorf("invalid GTP-U G-PDU header")
	}
	packetLength := basicLength + int(binary.BigEndian.Uint16(packet[2:4]))
	if packetLength > len(packet) {
		return "", nil, fmt.Errorf("truncated GTP-U payload")
	}
	offset := basicLength
	flags := packet[0]
	if flags&(constant.IS_NEXT_EXTENSION_HEADER|constant.IS_SEQUENCE_NUMBER|constant.IS_N_PDU_NUMBER) != 0 {
		offset += 4
		if offset > packetLength {
			return "", nil, fmt.Errorf("truncated GTP-U optional fields")
		}
	}
	if flags&constant.IS_NEXT_EXTENSION_HEADER != 0 {
		next := packet[offset-1]
		for next != constant.NEXT_EXTENSION_HEADER_TYPE_NO_MORE_EXTENSION_HEADERS {
			if offset >= packetLength {
				return "", nil, fmt.Errorf("missing GTP-U extension header")
			}
			size := int(packet[offset]) * 4
			if size == 0 || offset+size > packetLength {
				return "", nil, fmt.Errorf("invalid GTP-U extension header length")
			}
			offset += size
			next = packet[offset-1]
		}
	}
	return hex.EncodeToString(packet[4:8]), packet[offset:packetLength], nil
}
