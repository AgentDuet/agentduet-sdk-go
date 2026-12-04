package agentduet

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/gorilla/websocket"
)

func (c *Call) wakeAudio() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// SendAudio queues mono signed 16-bit little-endian PCM. ErrBufferFull leaves the chunk unqueued.
func (c *Call) SendAudio(ctx context.Context, pcm []byte) error {
	if len(pcm)%2 != 0 {
		return fmt.Errorf("%w: PCM must contain complete 16-bit samples", ErrInvalidRequest)
	}
	if err := c.open(ctx, ""); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == CallStateTerminated {
		return ErrCallClosed
	}
	if len(pcm) > c.blob.Audio.BufferSize-c.buffer.Len() {
		return ErrBufferFull
	}
	c.buffer.Write(pcm)
	c.wakeAudio()
	return nil
}

// SendAudioBufferLen reports the number of PCM bytes waiting for send credit.
func (c *Call) SendAudioBufferLen() int { c.mu.Lock(); defer c.mu.Unlock(); return c.buffer.Len() }
func (c *Call) updateFlow(kind string, d Object) {
	unit := int64(c.blob.Audio.SampleRate / 1000 * 2)
	c.mu.Lock()
	defer c.mu.Unlock()
	if kind == "config" {
		ms := integer(d["frame_ms"])
		if ms <= 0 || ms > math.MaxInt64/unit {
			return
		}
		c.frameBytes = ms * unit
	} else {
		if d["track_id"] == nil || integer(d["track_id"]) != 0 || d["window_ms"] == nil || d["drained_ms"] == nil {
			return
		}
		window, drained := integer(d["window_ms"]), integer(d["drained_ms"])
		if window < 0 || drained < 0 || window > math.MaxInt64/unit || drained > math.MaxInt64/unit-window {
			return
		}
		c.windowBytes = window * unit
		c.drainedBytes = drained * unit
		c.haveFlow = true
	}
	c.wakeAudio()
}
func (c *Call) pumpAudio(v *socket) {
	for {
		select {
		case <-c.done:
			return
		case <-c.wake:
		}
		for {
			// An interrupt waits for any selected frame to finish its socket write.
			c.audioWrite.Lock()
			p := c.nextAudioFrame()
			if p == nil {
				c.audioWrite.Unlock()
				break
			}
			err := v.write(context.Background(), websocket.BinaryMessage, p)
			c.audioWrite.Unlock()
			if err != nil {
				c.terminate(Object{"reason": "transport_closed"})
				return
			}
		}
	}
}
func (c *Call) nextAudioFrame() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.haveFlow || c.state == CallStateTerminated {
		return nil
	}
	credit := c.windowBytes + c.drainedBytes - c.sentBytes
	n := min(credit, c.frameBytes, int64(c.buffer.Len()))
	if n <= 0 {
		return nil
	}
	p := make([]byte, 8+int(n))
	binary.BigEndian.PutUint16(p[2:], c.seq)
	binary.BigEndian.PutUint32(p[4:], uint32(c.sentBytes/int64(c.blob.Audio.SampleRate/1000*2)))
	copy(p[8:], c.buffer.Next(int(n)))
	c.seq++
	c.sentBytes += n
	return p
}
func playableFrame(p []byte) (byte, []byte, bool) {
	if len(p) < 8 || p[0] > 1 || p[1]&0x7c != 0 {
		return 0, nil, false
	}
	track, flags := p[0], p[1]
	p = p[8:]
	if flags&0x80 != 0 {
		if len(p) < 1 || int(p[0]) > len(p)-1 {
			return 0, nil, false
		}
		end := 1 + int(p[0])
		ext := p[1:end]
		p = p[end:]
		for len(ext) > 0 {
			if len(ext) < 2 || int(ext[1]) > len(ext)-2 {
				return 0, nil, false
			}
			ext = ext[2+int(ext[1]):]
		}
	}
	if flags&3 != 0 || len(p) == 0 || len(p)%2 != 0 {
		return 0, nil, false
	}
	return track, p, true
}
func (c *Call) receiveAudio(p []byte) {
	track, pcm, ok := playableFrame(p)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == CallStateTerminated {
		return
	}
	q := c.caller.audio
	if track == 1 {
		q = c.callee.audio
	}
	select {
	case q <- pcm:
		return
	default:
	}
	select {
	case <-q:
	default:
	}
	q <- pcm
}
