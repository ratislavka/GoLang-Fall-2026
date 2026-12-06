package task

import (
	"context"
	"errors"
	"strings"
)

type Processor interface {
	Process(input string) (Result, error)
}

// ContextProcessor is optional so existing processors still work.
type ContextProcessor interface {
	ProcessContext(ctx context.Context, input string) (Result, error)
}

type TextProcessor struct{}

func (tp TextProcessor) Process(input string) (Result, error) {
	return tp.ProcessContext(context.Background(), input)
}

func (tp TextProcessor) ProcessContext(ctx context.Context, input string) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if strings.TrimSpace(input) == "" {
		return Result{}, errors.New("cannot process empty text")
	}

	words := strings.Fields(input)
	charCount := 0
	vowelCount := 0

	// loop over lowercase runes so we dont have to check uppercase vowels separately
	lower := strings.ToLower(input)
	for _, r := range lower {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}

		if r != ' ' && r != '\n' && r != '\t' {
			charCount++
		}
		if r == 'a' || r == 'e' || r == 'i' || r == 'o' || r == 'u' {
			vowelCount++
		}
	}

	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	return Result{
		WordCount:  len(words),
		CharCount:  charCount,
		VowelCount: vowelCount,
	}, nil
}
