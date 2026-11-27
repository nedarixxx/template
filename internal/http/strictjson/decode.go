package strictjson

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"time"
)

var timeType = reflect.TypeOf(time.Time{})

func Decode(r io.Reader, dst any) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}

	vDec := json.NewDecoder(bytes.NewReader(data))
	if err := validateValue(vDec, reflect.TypeOf(dst)); err != nil {
		return err
	}
	if _, err := vDec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing data")
	}

	dDec := json.NewDecoder(bytes.NewReader(data))
	dDec.DisallowUnknownFields()
	return dDec.Decode(dst)
}

func validateValue(dec *json.Decoder, t reflect.Type) error {
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}

	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if tok == nil {
		return nil
	}

	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}

	switch delim {
	case '{':
		if t != nil && t.Kind() == reflect.Struct && t != timeType {
			return validateObject(dec, allowedStructFields(t))
		}
		return skipComposite(dec, '{')
	case '[':
		var elemType reflect.Type
		if t != nil && (t.Kind() == reflect.Slice || t.Kind() == reflect.Array) {
			elemType = t.Elem()
		}
		return validateArray(dec, elemType)
	default:
		return nil
	}
}

func validateObject(dec *json.Decoder, allowed map[string]reflect.Type) error {
	seen := make(map[string]struct{}, len(allowed))
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := keyTok.(string)
		if !ok {
			return errors.New("expected string object key")
		}
		if _, dup := seen[key]; dup {
			return fmt.Errorf("duplicate field %q", key)
		}
		seen[key] = struct{}{}

		fieldType, exists := allowed[key]
		if !exists {
			return fmt.Errorf("unknown field %q", key)
		}
		if err := validateValue(dec, fieldType); err != nil {
			return err
		}
	}
	_, err := dec.Token()
	return err
}

func validateArray(dec *json.Decoder, elemType reflect.Type) error {
	for dec.More() {
		if err := validateValue(dec, elemType); err != nil {
			return err
		}
	}
	_, err := dec.Token()
	return err
}

func skipValue(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	return skipComposite(dec, delim)
}

func skipComposite(dec *json.Decoder, delim json.Delim) error {
	switch delim {
	case '{':
		for dec.More() {
			if _, err := dec.Token(); err != nil {
				return err
			}
			if err := skipValue(dec); err != nil {
				return err
			}
		}
	case '[':
		for dec.More() {
			if err := skipValue(dec); err != nil {
				return err
			}
		}
	}
	_, err := dec.Token()
	return err
}

func allowedStructFields(t reflect.Type) map[string]reflect.Type {
	fields := make(map[string]reflect.Type, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name := strings.Split(tag, ",")[0]
		if name == "" {
			name = f.Name
		}
		fields[name] = f.Type
	}
	return fields
}
