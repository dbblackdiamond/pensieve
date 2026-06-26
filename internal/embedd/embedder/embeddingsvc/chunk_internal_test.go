package embeddingsvc

import (
	"math"
	"strings"
	"testing"
)

func TestChunkByTokensShortTextIsSingleChunkUnchanged(t *testing.T) {
	text := "discussing timeseries databases"
	got := chunkByTokens(text, 512)
	if len(got) != 1 || got[0] != text {
		t.Fatalf("short text = %v, want one unchanged chunk", got)
	}
}

func TestChunkByTokensSplitsLongTextWithinBudget(t *testing.T) {
	maxTokens := 8
	maxChars := int(float64(maxTokens) * approxCharsPerToken * tokenSafetyMargin)
	// ~60 words -> must split into several chunks, each within the char budget.
	text := strings.TrimSpace(strings.Repeat("alpha beta gamma delta ", 15))
	got := chunkByTokens(text, maxTokens)
	if len(got) < 2 {
		t.Fatalf("expected multiple chunks, got %d", len(got))
	}
	for i, c := range got {
		if n := len([]rune(c)); n > maxChars {
			t.Fatalf("chunk %d has %d runes, exceeds budget %d", i, n, maxChars)
		}
		if strings.TrimSpace(c) == "" {
			t.Fatalf("chunk %d is blank", i)
		}
	}
	// No content lost (whitespace is normalized by Fields, words preserved in order).
	if joined := strings.Join(got, " "); joined != text {
		t.Fatalf("rejoined chunks != original\n got: %q\nwant: %q", joined, text)
	}
}

func TestChunkByTokensHardSplitsOverlongToken(t *testing.T) {
	maxTokens := 2
	maxChars := int(float64(maxTokens) * approxCharsPerToken * tokenSafetyMargin) // small
	long := strings.Repeat("x", maxChars*3+1)                                     // a single over-budget "word"
	got := chunkByTokens(long, maxTokens)
	if len(got) < 2 {
		t.Fatalf("overlong token not split: %d chunks", len(got))
	}
	for i, c := range got {
		if n := len([]rune(c)); n > maxChars {
			t.Fatalf("hard-split chunk %d has %d runes > budget %d", i, n, maxChars)
		}
	}
	if joined := strings.Join(got, ""); joined != long {
		t.Fatalf("hard-split lost characters")
	}
}

func TestMeanPool(t *testing.T) {
	got := meanPool([][]float32{{1, 0, 4}, {3, 2, 0}})
	want := []float32{2, 1, 2}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("meanPool[%d] = %v, want %v", i, got[i], want[i])
		}
	}
}

func TestL2Normalize(t *testing.T) {
	v := l2normalize([]float32{3, 4}) // norm 5 -> 0.6, 0.8
	if math.Abs(float64(v[0])-0.6) > 1e-6 || math.Abs(float64(v[1])-0.8) > 1e-6 {
		t.Fatalf("l2normalize = %v, want [0.6 0.8]", v)
	}
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if math.Abs(sum-1) > 1e-6 {
		t.Fatalf("normalized vector not unit length: |v|^2 = %v", sum)
	}
	// A zero vector is returned unchanged (no divide-by-zero).
	if z := l2normalize([]float32{0, 0}); z[0] != 0 || z[1] != 0 {
		t.Fatalf("zero vector mutated: %v", z)
	}
}
