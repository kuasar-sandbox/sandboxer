package diffstore

import (
	"context"
	"errors"
)

// OpenEndedView opens an existing quiescent upper read-only. The caller must
// hold the retained state's DirectoryOwner until the view is closed.
func OpenEndedView(ctx context.Context, path string, versioned bool, expected Options) (ExportView, error) {
	if versioned {
		info, err := Probe(path)
		if err != nil {
			return nil, err
		}
		if info.DiffID != expected.DiffID || info.BaseID != expected.BaseID || info.LogicalSize != expected.LogicalSize {
			return nil, errors.New("ended disk identity, base or capacity mismatch")
		}
		if expected.RequireEncryption && !info.Encrypted {
			return nil, ErrPlaintextForbidden
		}
		return OpenExport(ctx, path, "", expected.Key)
	}
	var enc *diffEncryption
	var err error
	if expected.Key != nil {
		enc, err = newDiffEncryption(*expected.Key)
		if err != nil {
			return nil, err
		}
	}
	d, err := openExistingDiffFile(path, enc, expected.RequireEncryption, true)
	if err != nil {
		return nil, err
	}
	if d.logicalSize != expected.LogicalSize {
		return nil, errors.Join(errors.New("ended disk capacity mismatch"), d.Close())
	}
	return &endedSingleView{singleDiffSource: &singleDiffSource{diff: d}}, nil
}

type endedSingleView struct{ *singleDiffSource }

func (v *endedSingleView) Close() error { return v.diff.Close() }
