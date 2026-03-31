package sharestream

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	auFlagKeyFrame = 1 << 0
)

type accessUnit struct {
	data      []byte
	timestamp uint64
	key       bool
}

type initPayload struct {
	Type       string `json:"type"`
	Generation uint64 `json:"generation"`
	Codec      string `json:"codec"`
	VPS        string `json:"vps,omitempty"`
	SPS        string `json:"sps,omitempty"`
	PPS        string `json:"pps,omitempty"`
}

type controlPayload struct {
	Type       string `json:"type"`
	Generation uint64 `json:"generation"`
	Message    string `json:"message,omitempty"`
}

type hevcState struct {
	assembler     accessUnitAssembler
	started       bool
	lastTimestamp uint64
	generation    uint64
	clockStart    time.Time
}

func newHEVCState() *hevcState {
	return &hevcState{
		generation: 1,
		clockStart: time.Now(),
	}
}

func (s *hevcState) nextTimestamp() uint64 {
	now := uint64(time.Since(s.clockStart).Microseconds())
	if now == 0 {
		now = 1
	}
	if now <= s.lastTimestamp {
		now = s.lastTimestamp + 1
	}
	s.lastTimestamp = now
	return now
}

func (s *hevcState) pushChunk(chunk []byte) ([]accessUnit, error) {
	rawUnits, err := s.assembler.push(chunk)
	if err != nil {
		return nil, err
	}

	return s.wrapUnits(rawUnits), nil
}

func (s *hevcState) flush() ([]accessUnit, error) {
	rawUnits, err := s.assembler.flush()
	if err != nil {
		return nil, err
	}

	return s.wrapUnits(rawUnits), nil
}

func (s *hevcState) wrapUnits(rawUnits []rawAccessUnit) []accessUnit {
	if len(rawUnits) == 0 {
		return nil
	}

	units := make([]accessUnit, 0, len(rawUnits))
	for _, unit := range rawUnits {
		s.started = true
		units = append(units, accessUnit{
			data:      unit.data,
			timestamp: s.nextTimestamp(),
			key:       unit.key,
		})
	}

	return units
}

func (s *hevcState) currentInit() *initPayload {
	if !s.assembler.hasParameterSets() || s.assembler.codec == "" {
		return nil
	}

	return &initPayload{
		Type:       "init",
		Generation: s.generation,
		Codec:      s.assembler.codec,
		VPS:        base64.StdEncoding.EncodeToString(s.assembler.latestVPS),
		SPS:        base64.StdEncoding.EncodeToString(s.assembler.latestSPS),
		PPS:        base64.StdEncoding.EncodeToString(s.assembler.latestPPS),
	}
}

func encodeAccessUnitMessage(unit accessUnit) []byte {
	message := make([]byte, 9+len(unit.data))
	if unit.key {
		message[0] = auFlagKeyFrame
	}
	binary.BigEndian.PutUint64(message[1:9], unit.timestamp)
	copy(message[9:], unit.data)
	return message
}

type rawAccessUnit struct {
	data []byte
	key  bool
}

type accessUnitAssembler struct {
	scanner annexBScanner

	pendingPrefix [][]byte
	current       [][]byte
	currentHasVCL bool
	currentIsKey  bool

	latestVPS []byte
	latestSPS []byte
	latestPPS []byte
	codec     string
}

func (a *accessUnitAssembler) push(chunk []byte) ([]rawAccessUnit, error) {
	nalUnits := a.scanner.feed(chunk)
	return a.pushNALUnits(nalUnits)
}

func (a *accessUnitAssembler) flush() ([]rawAccessUnit, error) {
	nalUnits := a.scanner.flush()
	output, err := a.pushNALUnits(nalUnits)
	if err != nil {
		return nil, err
	}

	if a.currentHasVCL {
		output = append(output, a.emitCurrent())
	}

	return output, nil
}

func (a *accessUnitAssembler) pushNALUnits(nalUnits [][]byte) ([]rawAccessUnit, error) {
	var output []rawAccessUnit
	for _, nalUnit := range nalUnits {
		units, err := a.pushNALUnit(nalUnit)
		if err != nil {
			return nil, err
		}
		output = append(output, units...)
	}

	return output, nil
}

func (a *accessUnitAssembler) pushNALUnit(nalUnit []byte) ([]rawAccessUnit, error) {
	nalType := hevcNALType(nalUnit)
	a.cacheParameterSet(nalType, nalUnit)

	if isHEVCVCL(nalType) {
		firstSlice, err := firstSliceSegmentInPicture(nalUnit)
		if err != nil {
			return nil, err
		}

		var output []rawAccessUnit
		if firstSlice {
			if a.currentHasVCL {
				output = append(output, a.emitCurrent())
			}
			a.current = append([][]byte(nil), a.pendingPrefix...)
			a.pendingPrefix = a.pendingPrefix[:0]
			a.currentHasVCL = false
			a.currentIsKey = false
		} else if !a.currentHasVCL && len(a.current) == 0 {
			a.current = append([][]byte(nil), a.pendingPrefix...)
			a.pendingPrefix = a.pendingPrefix[:0]
		}

		a.current = append(a.current, cloneBytes(nalUnit))
		a.currentHasVCL = true
		if nalType >= 16 && nalType <= 23 {
			a.currentIsKey = true
		}

		return output, nil
	}

	if isHEVCPrefixNAL(nalType) {
		var output []rawAccessUnit
		if a.currentHasVCL {
			output = append(output, a.emitCurrent())
		}
		a.pendingPrefix = append(a.pendingPrefix, cloneBytes(nalUnit))
		return output, nil
	}

	if a.currentHasVCL {
		a.current = append(a.current, cloneBytes(nalUnit))
	} else {
		a.pendingPrefix = append(a.pendingPrefix, cloneBytes(nalUnit))
	}

	return nil, nil
}

func (a *accessUnitAssembler) emitCurrent() rawAccessUnit {
	units := a.current
	a.current = nil
	a.currentHasVCL = false
	key := a.currentIsKey
	a.currentIsKey = false

	if key && a.hasParameterSets() {
		withParamSets := make([][]byte, 0, len(units)+3)
		if !containsNALType(units, 32) {
			withParamSets = append(withParamSets, cloneBytes(a.latestVPS))
		}
		if !containsNALType(units, 33) {
			withParamSets = append(withParamSets, cloneBytes(a.latestSPS))
		}
		if !containsNALType(units, 34) {
			withParamSets = append(withParamSets, cloneBytes(a.latestPPS))
		}
		withParamSets = append(withParamSets, units...)
		units = withParamSets
	}

	return rawAccessUnit{
		key:  key,
		data: packAnnexB(units),
	}
}

func (a *accessUnitAssembler) hasParameterSets() bool {
	return len(a.latestVPS) > 0 && len(a.latestSPS) > 0 && len(a.latestPPS) > 0
}

func (a *accessUnitAssembler) cacheParameterSet(nalType byte, nalUnit []byte) {
	switch nalType {
	case 32:
		a.latestVPS = cloneBytes(nalUnit)
		if codec, err := buildHEVCCodecString(a.latestVPS); err == nil {
			a.codec = codec
		}
	case 33:
		a.latestSPS = cloneBytes(nalUnit)
	case 34:
		a.latestPPS = cloneBytes(nalUnit)
	}
}

type annexBScanner struct {
	buffer []byte
}

func (s *annexBScanner) feed(chunk []byte) [][]byte {
	s.buffer = append(s.buffer, chunk...)

	startCodes := findStartCodes(s.buffer)
	if len(startCodes) < 2 {
		if len(startCodes) == 1 && startCodes[0].index > 0 {
			s.buffer = append([]byte(nil), s.buffer[startCodes[0].index:]...)
		}
		return nil
	}

	nalUnits := make([][]byte, 0, len(startCodes)-1)
	for i := 0; i < len(startCodes)-1; i++ {
		start := startCodes[i]
		next := startCodes[i+1]
		nal := s.buffer[start.index+start.length : next.index]
		if len(nal) > 0 {
			nalUnits = append(nalUnits, cloneBytes(nal))
		}
	}

	last := startCodes[len(startCodes)-1]
	s.buffer = append([]byte(nil), s.buffer[last.index:]...)
	return nalUnits
}

func (s *annexBScanner) flush() [][]byte {
	if len(s.buffer) == 0 {
		return nil
	}

	startCodes := findStartCodes(s.buffer)
	saved := s.buffer
	s.buffer = nil

	if len(startCodes) == 0 {
		return nil
	}

	last := startCodes[len(startCodes)-1]
	nal := saved[last.index+last.length:]
	if len(nal) == 0 {
		return nil
	}

	return [][]byte{cloneBytes(nal)}
}

type startCode struct {
	index  int
	length int
}

func findStartCodes(buffer []byte) []startCode {
	startCodes := make([]startCode, 0)
	for i := 0; i+3 < len(buffer); i++ {
		if buffer[i] != 0 || buffer[i+1] != 0 {
			continue
		}
		if buffer[i+2] == 1 {
			startCodes = append(startCodes, startCode{index: i, length: 3})
			i += 2
			continue
		}
		if buffer[i+2] == 0 && buffer[i+3] == 1 {
			startCodes = append(startCodes, startCode{index: i, length: 4})
			i += 3
		}
	}
	return startCodes
}

func hevcNALType(nalUnit []byte) byte {
	if len(nalUnit) == 0 {
		return 0
	}
	return (nalUnit[0] >> 1) & 0x3F
}

func isHEVCVCL(nalType byte) bool {
	return nalType <= 31
}

func isHEVCPrefixNAL(nalType byte) bool {
	switch nalType {
	case 32, 33, 34, 35, 39:
		return true
	default:
		return false
	}
}

func firstSliceSegmentInPicture(nalUnit []byte) (bool, error) {
	if len(nalUnit) < 3 {
		return false, errors.New("NAL unit is too short")
	}

	rbsp := removeEmulationPreventionBytes(nalUnit[2:])
	if len(rbsp) == 0 {
		return false, errors.New("slice RBSP is empty")
	}

	return rbsp[0]&0x80 != 0, nil
}

func removeEmulationPreventionBytes(data []byte) []byte {
	output := make([]byte, 0, len(data))
	for i := 0; i < len(data); i++ {
		if i >= 2 && data[i] == 0x03 && data[i-1] == 0x00 && data[i-2] == 0x00 {
			continue
		}
		output = append(output, data[i])
	}
	return output
}

func packAnnexB(units [][]byte) []byte {
	total := 0
	for _, unit := range units {
		total += 4 + len(unit)
	}

	packed := make([]byte, 0, total)
	for _, unit := range units {
		packed = append(packed, 0, 0, 0, 1)
		packed = append(packed, unit...)
	}

	return packed
}

func containsNALType(units [][]byte, nalType byte) bool {
	for _, unit := range units {
		if hevcNALType(unit) == nalType {
			return true
		}
	}
	return false
}

func cloneBytes(data []byte) []byte {
	if len(data) == 0 {
		return nil
	}

	cloned := make([]byte, len(data))
	copy(cloned, data)
	return cloned
}

func buildHEVCCodecString(vpsNAL []byte) (string, error) {
	if len(vpsNAL) < 3 {
		return "", errors.New("VPS is too short")
	}

	rbsp := removeEmulationPreventionBytes(vpsNAL[2:])
	if len(rbsp) < 16 {
		return "", errors.New("VPS RBSP is too short")
	}

	ptl := rbsp[4:16]
	profileSpace := (ptl[0] >> 6) & 0x03
	tierFlag := (ptl[0] >> 5) & 0x01
	profileIDC := ptl[0] & 0x1F
	compatibilityValue := reverseBits32(binary.BigEndian.Uint32(ptl[1:5]))
	levelIDC := ptl[11]

	profilePrefix := []string{"", "A", "B", "C"}[profileSpace]
	compatibility := strings.ToUpper(fmt.Sprintf("%X", compatibilityValue))
	tier := "L"
	if tierFlag != 0 {
		tier = "H"
	}

	suffix := fmt.Sprintf("%s%d.%s.%s%d.%s", profilePrefix, profileIDC, compatibility, tier, levelIDC, formatConstraintBytes(ptl[5:11]))
	return "hev1." + suffix, nil
}

func reverseBits32(value uint32) uint32 {
	value = (value&0x55555555)<<1 | (value>>1)&0x55555555
	value = (value&0x33333333)<<2 | (value>>2)&0x33333333
	value = (value&0x0F0F0F0F)<<4 | (value>>4)&0x0F0F0F0F
	value = (value&0x00FF00FF)<<8 | (value>>8)&0x00FF00FF
	return value<<16 | value>>16
}

func formatConstraintBytes(bytes []byte) string {
	end := len(bytes)
	for end > 0 && bytes[end-1] == 0 {
		end--
	}
	if end == 0 {
		return "00"
	}

	parts := make([]string, 0, end)
	for _, b := range bytes[:end] {
		parts = append(parts, fmt.Sprintf("%02X", b))
	}
	return strings.Join(parts, ".")
}
