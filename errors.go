package gogravity

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
)

var (
	ErrGravity = errors.New("gravity")

	ErrPing        = errors.Join(ErrGravity, errors.New("ping error"))
	ErrCreateTopic = errors.Join(ErrGravity, errors.New("create topic error"))
	ErrCompleteJob = errors.Join(ErrGravity, errors.New("complete job error"))
	ErrFailJob     = errors.Join(ErrGravity, errors.New("fail job error"))
	ErrReturnJob   = errors.Join(ErrGravity, errors.New("return job error"))

	ErrEnqueueJob     = errors.Join(ErrGravity, errors.New("enqueue job error"))
	ErrTryDequeueJob  = errors.Join(ErrGravity, errors.New("try dequeue job error"))
	ErrNoJob          = errors.Join(ErrGravity, errors.New("no job"))
	ErrAddSchedule    = errors.Join(ErrGravity, errors.New("add schedule error"))
	ErrRemoveSchedule = errors.Join(ErrGravity, errors.New("remove schedule error"))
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
