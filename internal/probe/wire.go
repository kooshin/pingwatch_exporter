package probe

import (
	"encoding/binary"
	"errors"
)

const (
	payloadHeaderSize = 24
	payloadVersion    = 1
)

var payloadMagic = [4]byte{'P', 'W', 'A', 'T'}

func encodePayload(size int, instanceID, probeID uint64) ([]byte, error) {
	if size < payloadHeaderSize {
		return nil, errors.New("payload is shorter than PingWatch header")
	}
	payload := make([]byte, size)
	copy(payload[:4], payloadMagic[:])
	payload[4] = payloadVersion
	binary.BigEndian.PutUint64(payload[8:16], instanceID)
	binary.BigEndian.PutUint64(payload[16:24], probeID)
	return payload, nil
}

func decodePayload(payload []byte) (instanceID, probeID uint64, ok bool) {
	if len(payload) < payloadHeaderSize || string(payload[:4]) != string(payloadMagic[:]) ||
		payload[4] != payloadVersion || payload[5] != 0 || payload[6] != 0 || payload[7] != 0 {
		return 0, 0, false
	}
	instanceID = binary.BigEndian.Uint64(payload[8:16])
	probeID = binary.BigEndian.Uint64(payload[16:24])
	return instanceID, probeID, probeID != 0
}
