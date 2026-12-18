package sr

import (
	"encoding/binary"
	"fmt"
)

func decodeMessageIndexes(payload []byte) ([]int, []byte, error) {
	length, used, err := readZigZag(payload)
	if err != nil {
		return nil, nil, fmt.Errorf("read protobuf message-index count: %w", err)
	}
	rest := payload[used:]
	if length == 0 {
		return []int{0}, rest, nil
	}
	if length < 0 || length > 64 {
		return nil, nil, fmt.Errorf("invalid protobuf message-index count %d", length)
	}
	indexes := make([]int, 0, length)
	for i := int64(0); i < length; i++ {
		index, used, err := readZigZag(rest)
		if err != nil {
			return nil, nil, fmt.Errorf("read protobuf message index: %w", err)
		}
		if index < 0 || index > 1<<20 {
			return nil, nil, fmt.Errorf("invalid protobuf message index %d", index)
		}
		indexes = append(indexes, int(index))
		rest = rest[used:]
	}
	return indexes, rest, nil
}

func readZigZag(data []byte) (int64, int, error) {
	value, used := binary.Uvarint(data)
	if used == 0 {
		return 0, 0, fmt.Errorf("truncated varint")
	}
	if used < 0 {
		return 0, 0, fmt.Errorf("varint overflows int64")
	}
	return int64(value>>1) ^ -int64(value&1), used, nil
}
