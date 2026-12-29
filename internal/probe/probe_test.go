package probe

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVerifyOutput(t *testing.T) {
	orig := MediaInfo{VideoCodec: "h264", AudioCodec: "aac", DurationSecs: 1000, SizeBytes: 5000}

	tests := []struct {
		name        string
		encoded     MediaInfo
		expectCodec string
		wantErr     string
	}{
		{
			name:        "valid av1 within 2 percent",
			encoded:     MediaInfo{VideoCodec: "av1", AudioCodec: "opus", DurationSecs: 990, SizeBytes: 2000},
			expectCodec: "av1",
		},
		{
			name:        "empty file",
			encoded:     MediaInfo{VideoCodec: "av1", DurationSecs: 1000, SizeBytes: 0},
			expectCodec: "av1",
			wantErr:     "empty",
		},
		{
			name:        "missing video stream",
			encoded:     MediaInfo{VideoCodec: "", AudioCodec: "opus", DurationSecs: 1000, SizeBytes: 1000},
			expectCodec: "av1",
			wantErr:     "no video stream",
		},
		{
			name:        "wrong codec",
			encoded:     MediaInfo{VideoCodec: "hevc", DurationSecs: 1000, SizeBytes: 2000},
			expectCodec: "av1",
			wantErr:     "expected video codec",
		},
		{
			name:        "duration mismatch",
			encoded:     MediaInfo{VideoCodec: "av1", DurationSecs: 950, SizeBytes: 2000},
			expectCodec: "av1",
			wantErr:     "duration mismatch",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := VerifyOutput(orig, tc.encoded, tc.expectCodec)
			if tc.wantErr == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
				}
			}
		})
	}
}

func TestFFProberParsesJSON(t *testing.T) {
	tmp := t.TempDir()
	fakeBin := filepath.Join(tmp, "fake-ffprobe")
	script := `#!/bin/sh
cat <<'EOF'
{
  "streams": [
    {"codec_type": "video", "codec_name": "av1"},
    {"codec_type": "audio", "codec_name": "opus"}
  ],
  "format": {
    "duration": "123.45",
    "size": "456789"
  }
}
EOF
`
	if err := os.WriteFile(fakeBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake ffprobe: %v", err)
	}

	prober := &FFProber{Binary: fakeBin}
	info, err := prober.Probe(context.Background(), "/does/not/matter.mkv")
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if info.VideoCodec != "av1" || info.AudioCodec != "opus" || info.DurationSecs != 123.45 || info.SizeBytes != 456789 {
		t.Fatalf("unexpected MediaInfo: %+v", info)
	}
}
