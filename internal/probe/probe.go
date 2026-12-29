package probe

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strconv"
)

type MediaInfo struct {
	VideoCodec   string  `json:"video_codec"`
	AudioCodec   string  `json:"audio_codec"`
	DurationSecs float64 `json:"duration_secs"`
	SizeBytes    int64   `json:"size_bytes"`
}

type Prober interface {
	Probe(ctx context.Context, path string) (MediaInfo, error)
}

type FFProber struct {
	Binary string
}

func NewFFProber() *FFProber {
	return &FFProber{Binary: "ffprobe"}
}

type ffprobeOutput struct {
	Streams []struct {
		CodecType string `json:"codec_type"`
		CodecName string `json:"codec_name"`
	} `json:"streams"`
	Format struct {
		Duration string `json:"duration"`
		Size     string `json:"size"`
	} `json:"format"`
}

func (f *FFProber) Probe(ctx context.Context, path string) (MediaInfo, error) {
	bin := f.Binary
	if bin == "" {
		bin = "ffprobe"
	}
	cmd := exec.CommandContext(ctx, bin,
		"-v", "quiet",
		"-print_format", "json",
		"-show_format",
		"-show_streams",
		path,
	)
	out, err := cmd.Output()
	if err != nil {
		return MediaInfo{}, fmt.Errorf("ffprobe %s: %w", path, err)
	}
	var parsed ffprobeOutput
	if err := json.Unmarshal(out, &parsed); err != nil {
		return MediaInfo{}, fmt.Errorf("parse ffprobe output: %w", err)
	}
	var info MediaInfo
	for _, s := range parsed.Streams {
		if s.CodecType == "video" && info.VideoCodec == "" {
			info.VideoCodec = s.CodecName
		}
		if s.CodecType == "audio" && info.AudioCodec == "" {
			info.AudioCodec = s.CodecName
		}
	}
	if parsed.Format.Duration != "" {
		info.DurationSecs, _ = strconv.ParseFloat(parsed.Format.Duration, 64)
	}
	if parsed.Format.Size != "" {
		info.SizeBytes, _ = strconv.ParseInt(parsed.Format.Size, 10, 64)
	}
	if info.SizeBytes == 0 {
		if st, err := os.Stat(path); err == nil {
			info.SizeBytes = st.Size()
		}
	}
	return info, nil
}

// VerifyOutput ensures the encoded file is non-empty, has a valid video stream,
// and matches the original duration within tolerance (max(2s, 2%)).
func VerifyOutput(orig, encoded MediaInfo, expectCodec string) error {
	if encoded.SizeBytes <= 0 {
		return errors.New("encoded output is empty")
	}
	if encoded.VideoCodec == "" {
		return errors.New("encoded output has no video stream")
	}
	if expectCodec != "" && encoded.VideoCodec != expectCodec {
		return fmt.Errorf("expected video codec %q, got %q", expectCodec, encoded.VideoCodec)
	}
	if orig.DurationSecs > 0 && encoded.DurationSecs > 0 {
		diff := math.Abs(orig.DurationSecs - encoded.DurationSecs)
		tolerance := math.Max(2.0, orig.DurationSecs*0.02)
		if diff > tolerance {
			return fmt.Errorf("duration mismatch: orig=%.2fs encoded=%.2fs (tolerance=%.2fs)", orig.DurationSecs, encoded.DurationSecs, tolerance)
		}
	}
	return nil
}
