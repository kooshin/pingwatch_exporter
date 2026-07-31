package probe

import "testing"

func TestPayloadRoundTrip(t *testing.T) {
	payload, err := encodePayload(56, 42, 99)
	if err != nil {
		t.Fatal(err)
	}
	instanceID, probeID, ok := decodePayload(payload)
	if !ok || instanceID != 42 || probeID != 99 {
		t.Fatalf("decoded (%d, %d, %v)", instanceID, probeID, ok)
	}
}

func TestPayloadRejectsMalformed(t *testing.T) {
	payload := make([]byte, 24)
	if _, _, ok := decodePayload(payload); ok {
		t.Fatal("accepted malformed payload")
	}
	if _, err := encodePayload(23, 1, 1); err == nil {
		t.Fatal("accepted undersized payload")
	}
}
