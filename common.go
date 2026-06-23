package gogravity

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
)

type apioResponse[T any] struct {
	Status bool `json:"status"`
	Data   *T   `json:"data"`
	Error  *struct {
		Name    *string `json:"name"`
		Message *string `json:"message"`
	} `json:"error"`
}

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
