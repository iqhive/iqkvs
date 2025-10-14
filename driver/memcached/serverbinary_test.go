package memcached

import (
	"bufio"
	"encoding/binary"
	"io"
	"strconv"
)

// writeBinaryReply writes one binary response.
func writeBinaryReply(w *bufio.Writer, opcode byte, status uint16, opaque uint32, cas uint64, extras, key, value []byte) {
	var header [binaryHeaderBytes]byte
	header[0] = binaryReplyMagic
	header[1] = opcode
	binary.BigEndian.PutUint16(header[2:4], uint16(len(key)))
	header[4] = byte(len(extras))
	binary.BigEndian.PutUint16(header[6:8], status)
	binary.BigEndian.PutUint32(header[8:12], uint32(len(extras)+len(key)+len(value)))
	binary.BigEndian.PutUint32(header[12:16], opaque)
	binary.BigEndian.PutUint64(header[16:24], cas)
	_, _ = w.Write(header[:])
	_, _ = w.Write(extras)
	_, _ = w.Write(key)
	_, _ = w.Write(value)
}

// handleBinary reads and answers one binary command.
func (s *fakeServer) handleBinary(r *bufio.Reader, w *bufio.Writer) error {
	var header [binaryHeaderBytes]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return err
	}
	var (
		opcode    = header[1]
		keyLen    = int(binary.BigEndian.Uint16(header[2:4]))
		extrasLen = int(header[4])
		bodyLen   = int(binary.BigEndian.Uint32(header[8:12]))
		opaque    = binary.BigEndian.Uint32(header[12:16])
		cas       = binary.BigEndian.Uint64(header[16:24])
	)
	if bodyLen < keyLen+extrasLen {
		return io.ErrUnexpectedEOF
	}
	body := make([]byte, bodyLen)
	if _, err := io.ReadFull(r, body); err != nil {
		return err
	}
	extras := body[:extrasLen]
	key := string(body[extrasLen : extrasLen+keyLen])
	value := body[extrasLen+keyLen:]
	s.record("binary:" + strconv.Itoa(int(opcode)) + " " + key)

	switch opcode {
	case binaryOpGet, binaryOpGetKQ, binaryOpGAT:
		s.binaryGet(w, opcode, opaque, key, extras)
	case binaryOpSet, binaryOpAdd, binaryOpReplace:
		s.binaryStore(w, opcode, opaque, key, value, extras, cas)
	case binaryOpDelete:
		s.binaryDelete(w, opaque, key, cas)
	case binaryOpTouch:
		s.binaryTouch(w, opaque, key, extras)
	case binaryOpIncrement, binaryOpDecrement:
		s.binaryArithmetic(w, opcode, opaque, key, extras)
	case binaryOpNoOp:
		writeBinaryReply(w, opcode, binaryStatusOK, opaque, 0, nil, nil, nil)
	case binaryOpVersion:
		writeBinaryReply(w, opcode, binaryStatusOK, opaque, 0, nil, nil, []byte("1.6.99-iqkvs-fake"))
	case binaryOpFlush:
		s.mu.Lock()
		s.items = map[string]*fakeItem{}
		s.mu.Unlock()
		writeBinaryReply(w, opcode, binaryStatusOK, opaque, 0, nil, nil, nil)
	case binaryOpStat:
		s.binaryStats(w, opaque, key)
	default:
		writeBinaryReply(w, opcode, binaryStatusUnknown, opaque, 0, nil, nil, nil)
	}
	return nil
}

func (s *fakeServer) binaryGet(w *bufio.Writer, opcode byte, opaque uint32, key string, extras []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCount++
	it := s.liveLocked(key)
	if it == nil {
		if opcode == binaryOpGetKQ {
			// A quiet get says nothing about a miss, which is what makes a
			// pipelined batch of misses cost one reply rather than one each.
			return
		}
		writeBinaryReply(w, opcode, binaryStatusKeyNotFound, opaque, 0, nil, nil, nil)
		return
	}
	if opcode == binaryOpGAT && len(extras) >= 4 {
		it.exptime = s.deadline(int64(binary.BigEndian.Uint32(extras[:4])))
	}

	var flags [4]byte
	binary.BigEndian.PutUint32(flags[:], it.flags)
	replyKey := ""
	if opcode == binaryOpGetKQ {
		replyKey = key
	}
	writeBinaryReply(w, opcode, binaryStatusOK, opaque, it.cas, flags[:], []byte(replyKey), it.value)
}

func (s *fakeServer) binaryStore(w *bufio.Writer, opcode byte, opaque uint32, key string, value, extras []byte, cas uint64) {
	if len(extras) < 8 {
		writeBinaryReply(w, opcode, binaryStatusInvalid, opaque, 0, nil, nil, nil)
		return
	}
	flags := binary.BigEndian.Uint32(extras[0:4])
	exptime := int64(binary.BigEndian.Uint32(extras[4:8]))
	if int64(len(value)) > s.itemSizeMax {
		writeBinaryReply(w, opcode, binaryStatusValueTooLong, opaque, 0, nil, nil, nil)
		return
	}
	if s.full() {
		writeBinaryReply(w, opcode, binaryStatusOutOfMemory, opaque, 0, nil, nil, nil)
		return
	}

	mode := "set"
	switch opcode {
	case binaryOpAdd:
		mode = "add"
	case binaryOpReplace:
		mode = "replace"
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	code, newCAS := s.storeLocked(mode, key, value, flags, exptime, cas, cas != 0)
	switch code {
	case "HD":
		writeBinaryReply(w, opcode, binaryStatusOK, opaque, newCAS, nil, nil, nil)
	case "NS":
		if mode == "add" {
			// The protocol has one status for an add that found the key and
			// for a compare-and-swap that lost, and which it is follows from
			// what was asked.
			writeBinaryReply(w, opcode, binaryStatusKeyExists, opaque, 0, nil, nil, nil)
			return
		}
		writeBinaryReply(w, opcode, binaryStatusNotStored, opaque, 0, nil, nil, nil)
	case "EX":
		writeBinaryReply(w, opcode, binaryStatusKeyExists, opaque, 0, nil, nil, nil)
	case "NF":
		writeBinaryReply(w, opcode, binaryStatusKeyNotFound, opaque, 0, nil, nil, nil)
	}
}

func (s *fakeServer) binaryDelete(w *bufio.Writer, opaque uint32, key string, cas uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it := s.liveLocked(key)
	switch {
	case it == nil:
		writeBinaryReply(w, binaryOpDelete, binaryStatusKeyNotFound, opaque, 0, nil, nil, nil)
	case cas != 0 && it.cas != cas:
		writeBinaryReply(w, binaryOpDelete, binaryStatusKeyExists, opaque, 0, nil, nil, nil)
	default:
		delete(s.items, key)
		writeBinaryReply(w, binaryOpDelete, binaryStatusOK, opaque, 0, nil, nil, nil)
	}
}

func (s *fakeServer) binaryTouch(w *bufio.Writer, opaque uint32, key string, extras []byte) {
	if len(extras) < 4 {
		writeBinaryReply(w, binaryOpTouch, binaryStatusInvalid, opaque, 0, nil, nil, nil)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	it := s.liveLocked(key)
	if it == nil {
		writeBinaryReply(w, binaryOpTouch, binaryStatusKeyNotFound, opaque, 0, nil, nil, nil)
		return
	}
	it.exptime = s.deadline(int64(binary.BigEndian.Uint32(extras[:4])))
	writeBinaryReply(w, binaryOpTouch, binaryStatusOK, opaque, it.cas, nil, nil, nil)
}

func (s *fakeServer) binaryArithmetic(w *bufio.Writer, opcode byte, opaque uint32, key string, extras []byte) {
	if len(extras) < 20 {
		writeBinaryReply(w, opcode, binaryStatusInvalid, opaque, 0, nil, nil, nil)
		return
	}
	delta := binary.BigEndian.Uint64(extras[0:8])
	initial := binary.BigEndian.Uint64(extras[8:16])
	expiry := binary.BigEndian.Uint32(extras[16:20])

	s.mu.Lock()
	defer s.mu.Unlock()
	value, code := s.arithmeticLocked(key, delta, opcode == binaryOpDecrement,
		expiry != binaryNoCreate, initial, int64(expiry))
	switch {
	case code == "NF":
		writeBinaryReply(w, opcode, binaryStatusKeyNotFound, opaque, 0, nil, nil, nil)
	case code != "HD":
		writeBinaryReply(w, opcode, binaryStatusNotNumeric, opaque, 0, nil, nil, nil)
	default:
		var body [8]byte
		binary.BigEndian.PutUint64(body[:], value)
		writeBinaryReply(w, opcode, binaryStatusOK, opaque, s.items[key].cas, nil, nil, body[:])
	}
}

func (s *fakeServer) binaryStats(w *bufio.Writer, opaque uint32, arg string) {
	s.mu.Lock()
	pairs := s.statsLocked(arg)
	s.mu.Unlock()
	for _, pair := range pairs {
		writeBinaryReply(w, binaryOpStat, binaryStatusOK, opaque, 0, nil, []byte(pair[0]), []byte(pair[1]))
	}
	writeBinaryReply(w, binaryOpStat, binaryStatusOK, opaque, 0, nil, nil, nil)
}
