package gogravity

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
)

var (
	ErrPing        = errors.New("gravity: ping error")
	ErrCreateTopic = errors.New("gravity: create topic error")
	ErrCompleteJob = errors.New("gravity: complete job error")
	ErrFailJob     = errors.New("gravity: fail job error")
	ErrReturnJob   = errors.New("gravity: return job error")

	ErrEnqueueJob    = errors.New("gravity: enqueue job error")
	ErrTryDequeueJob = errors.New("gravity: try dequeue job error")
	ErrNoJob         = errors.New("gravity: no job")
	ErrListenJobs    = errors.New("gravity: listen jobs erro")
	ErrUnsbscribe    = errors.New("gravity: unsubscribe erro")

	ErrAddSchedule    = errors.New("gravity: add schedule error")
	ErrRemoveSchedule = errors.New("gravity: remove schedule error")
)

func buildError(body io.ReadCloser, mainErr error) error {
	var apioErr apioResponse[any]
	if err := json.NewDecoder(body).Decode(&apioErr); err != nil {
		return mainErr
	}

	if apioErr.Error == nil {
		return mainErr
	}

	var outErr []string
	if apioErr.Error.Name != nil {
		outErr = append(outErr, *apioErr.Error.Name)
	}
	if apioErr.Error.Message != nil {
		outErr = append(outErr, *apioErr.Error.Message)
	}

	return errors.Join(mainErr, errors.New(strings.Join(outErr, ": ")))
}

type UnsubFn func() error
