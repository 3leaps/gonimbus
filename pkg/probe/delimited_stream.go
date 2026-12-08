package probe

import (
	"regexp"
)

// delimitedStreamRunner executes one single-pass streaming delimited parser for
// all extractors sharing the same table framing (delimiter, has_header,
// skip_lines, header_match).
type delimitedStreamRunner struct {
	framing       delimitedFramingKey
	headerMatchRe *regexp.Regexp
	targets       []*delimitedStreamTarget
	byIndex       map[int]*delimitedStreamTarget
	reader        *chunkReader
	doneCh        chan struct{}
	done          bool
	closed        bool
	syntaxErr     error
	eofQuoteErr   error
	bytesFed      int64
	rowsRead      int64
}

func newDelimitedStreamRunner(framing delimitedFramingKey, headerMatchRe *regexp.Regexp, targets []*delimitedStreamTarget) *delimitedStreamRunner {
	byIndex := make(map[int]*delimitedStreamTarget, len(targets))
	for _, t := range targets {
		byIndex[t.extractorIndex] = t
	}
	cr := &chunkReader{
		feedCh: make(chan chunkMsg),
		needCh: make(chan struct{}),
	}
	r := &delimitedStreamRunner{
		framing:       framing,
		headerMatchRe: headerMatchRe,
		targets:       targets,
		byIndex:       byIndex,
		reader:        cr,
		doneCh:        make(chan struct{}),
	}
	go r.run()
	return r
}

func (r *delimitedStreamRunner) targetFor(extractorIndex int) *delimitedStreamTarget {
	return r.byIndex[extractorIndex]
}

func (r *delimitedStreamRunner) run() {
	defer close(r.doneCh)
	syntaxErr, eofQuoteErr := runDelimitedParse(r.reader, r.framing, r.headerMatchRe, r.targets, &r.rowsRead)
	r.syntaxErr = syntaxErr
	r.eofQuoteErr = eofQuoteErr
}

func (r *delimitedStreamRunner) feed(chunk []byte) {
	if r.done || r.closed || len(chunk) == 0 {
		return
	}
	r.bytesFed += int64(len(chunk))
	select {
	case r.reader.feedCh <- chunkMsg{data: chunk}:
	case <-r.doneCh:
		r.done = true
		return
	}
	select {
	case <-r.reader.needCh:
	case <-r.doneCh:
		r.done = true
	}
}

func (r *delimitedStreamRunner) finishEOF() {
	if r.done || r.closed {
		return
	}
	select {
	case r.reader.feedCh <- chunkMsg{eof: true}:
	case <-r.doneCh:
		r.done = true
		return
	}
	<-r.doneCh
	r.done = true
}

func (r *delimitedStreamRunner) close() {
	if r.closed {
		return
	}
	r.closed = true
	close(r.reader.feedCh)
	<-r.doneCh
	r.done = true
}
