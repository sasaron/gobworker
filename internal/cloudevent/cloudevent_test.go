package cloudevent_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/sasaron/gobworker/internal/cloudevent"
	"github.com/sasaron/gobworker/internal/worker"
)

type msg struct{}

func (msg) JobRef() worker.Ref { return worker.Ref{} }

func TestEncode_JSONData_StructuredBody(t *testing.T) {
	got, err := cloudevent.Encode(cloudevent.Event{
		ID: "order-42-created", Source: "/orders", Type: "com.example.order.created", Data: json.RawMessage(`{"order":42}`),
	})

	want := `{"specversion":"1.0","id":"order-42-created","source":"/orders","type":"com.example.order.created","data":{"order":42}}`
	if err != nil || string(got) != want {
		t.Errorf("Encode() = %s, %v, want %s", got, err, want)
	}
}

func TestEncode_NoData_BodyWithoutData(t *testing.T) {
	got, err := cloudevent.Encode(cloudevent.Event{ID: "order-42-deleted", Source: "/orders", Type: "com.example.order.deleted"})

	want := `{"specversion":"1.0","id":"order-42-deleted","source":"/orders","type":"com.example.order.deleted"}`
	if err != nil || string(got) != want {
		t.Errorf("Encode() = %s, %v, want %s", got, err, want)
	}
}

func TestEncode_NullData_BodyWithNullData(t *testing.T) {
	got, err := cloudevent.Encode(cloudevent.Event{ID: "e-1", Source: "/orders", Type: "t", Data: json.RawMessage(`null`)})

	want := `{"specversion":"1.0","id":"e-1","source":"/orders","type":"t","data":null}`
	if err != nil || string(got) != want {
		t.Errorf("Encode() = %s, %v, want %s", got, err, want)
	}
}

func TestEncode_DataWithSpaces_Compacted(t *testing.T) {
	got, err := cloudevent.Encode(cloudevent.Event{ID: "e-1", Source: "/orders", Type: "t", Data: json.RawMessage(" { \"order\" : 42 }\n")})

	want := `{"specversion":"1.0","id":"e-1","source":"/orders","type":"t","data":{"order":42}}`
	if err != nil || string(got) != want {
		t.Errorf("Encode() = %s, %v, want %s", got, err, want)
	}
}

func TestEncode_JSONContentType_WrittenBeforeData(t *testing.T) {
	got, err := cloudevent.Encode(cloudevent.Event{
		ID: "e-1", Source: "/orders", Type: "t", DataContentType: "application/vnd.example+json; charset=utf-8", Data: json.RawMessage(`[1]`),
	})

	want := `{"specversion":"1.0","id":"e-1","source":"/orders","type":"t","datacontenttype":"application/vnd.example+json; charset=utf-8","data":[1]}`
	if err != nil || string(got) != want {
		t.Errorf("Encode() = %s, %v, want %s", got, err, want)
	}
}

func TestEncode_XMLContentTypeWithStringData_Written(t *testing.T) {
	got, err := cloudevent.Encode(cloudevent.Event{
		ID: "e-1", Source: "/orders", Type: "t", DataContentType: "application/xml", Data: json.RawMessage(`"<order id=\"42\"/>"`),
	})

	want := `{"specversion":"1.0","id":"e-1","source":"/orders","type":"t","datacontenttype":"application/xml","data":"<order id=\"42\"/>"}`
	if err != nil || string(got) != want {
		t.Errorf("Encode() = %s, %v, want %s", got, err, want)
	}
}

func TestEncode_XMLContentTypeWithObjectData_Rejected(t *testing.T) {
	_, err := cloudevent.Encode(cloudevent.Event{
		ID: "e-1", Source: "/orders", Type: "t", DataContentType: "application/xml", Data: json.RawMessage(`{"order":42}`),
	})

	if want := `cloudevent: data under datacontenttype "application/xml" is not a JSON string`; err == nil || err.Error() != want {
		t.Errorf("Encode() error = %v, want %s", err, want)
	}
}

func TestEncode_ContentTypeNotMediaType_Rejected(t *testing.T) {
	for _, contentType := range []string{"json", "application/", "text/plain; charset"} {
		t.Run(contentType, func(t *testing.T) {
			_, err := cloudevent.Encode(cloudevent.Event{ID: "e-1", Source: "/orders", Type: "t", DataContentType: contentType})

			if want := `cloudevent: datacontenttype "` + contentType + `" is not a media type`; err == nil || err.Error() != want {
				t.Errorf("Encode() error = %v, want %s", err, want)
			}
		})
	}
}

func TestEncode_DataNotJSON_Rejected(t *testing.T) {
	_, err := cloudevent.Encode(cloudevent.Event{ID: "e-1", Source: "/orders", Type: "t", Data: json.RawMessage(`{"order":`)})

	if want := "cloudevent: data is not JSON"; err == nil || err.Error() != want {
		t.Errorf("Encode() error = %v, want %s", err, want)
	}
}

func TestEncode_EmptyRequiredAttribute_Rejected(t *testing.T) {
	cases := map[string]cloudevent.Event{
		"cloudevent: no id":     {Source: "/orders", Type: "t"},
		"cloudevent: no source": {ID: "e-1", Type: "t"},
		"cloudevent: no type":   {ID: "e-1", Source: "/orders"},
	}
	for want, e := range cases {
		t.Run(want, func(t *testing.T) {
			if _, err := cloudevent.Encode(e); err == nil || err.Error() != want {
				t.Errorf("Encode() error = %v, want %s", err, want)
			}
		})
	}
}

func TestEncode_DisallowedCharacterInAttribute_Rejected(t *testing.T) {
	cases := map[string]cloudevent.Event{
		`cloudevent: id "e\n1" has a character CloudEvents does not allow`:              {ID: "e\n1", Source: "/orders", Type: "t"},
		`cloudevent: source "/orders\u0085" has a character CloudEvents does not allow`: {ID: "e-1", Source: "/orders\u0085", Type: "t"},
		`cloudevent: type "t\ufffe" has a character CloudEvents does not allow`:         {ID: "e-1", Source: "/orders", Type: "t\ufffe"},
		`cloudevent: id "e\xff" has a character CloudEvents does not allow`:             {ID: "e\xff", Source: "/orders", Type: "t"},
	}
	for want, e := range cases {
		t.Run(want, func(t *testing.T) {
			if _, err := cloudevent.Encode(e); err == nil || err.Error() != want {
				t.Errorf("Encode() error = %v, want %s", err, want)
			}
		})
	}
}

func TestEncode_AmpersandInSource_NotEscaped(t *testing.T) {
	got, err := cloudevent.Encode(cloudevent.Event{ID: "e-1", Source: "https://example.com/orders?a=1&b=<2>", Type: "t"})

	want := `{"specversion":"1.0","id":"e-1","source":"https://example.com/orders?a=1&b=<2>","type":"t"}`
	if err != nil || string(got) != want {
		t.Errorf("Encode() = %s, %v, want %s", got, err, want)
	}
}

func TestDecode_Event_EnvelopeKeyedByType(t *testing.T) {
	got, err := cloudevent.Decode[msg]([]byte(`{
		"specversion" : "1.0",
		"type" : "com.example.someevent",
		"source" : "/mycontext",
		"subject": null,
		"id" : "C234-1234-1234",
		"time" : "2018-04-05T17:31:00Z",
		"comexampleextension1" : "value",
		"comexampleothervalue" : 5,
		"datacontenttype" : "application/json",
		"data" : {"appinfoA":"abc"}
	}`))

	want := worker.Envelope[msg]{
		Kind: worker.EventEnvelope,
		ID:   "C234-1234-1234",
		Type: "com.example.someevent",
		Key:  "com.example.someevent",
		Value: cloudevent.Event{
			ID: "C234-1234-1234", Source: "/mycontext", Type: "com.example.someevent",
			DataContentType: "application/json", Data: json.RawMessage(`{"appinfoA":"abc"}`),
		},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Decode() = %+v, %v, want %+v", got, err, want)
	}
}

func TestDecode_EncodedEvent_SameEvent(t *testing.T) {
	sent := cloudevent.Event{ID: "order-42-created", Source: "/orders", Type: "com.example.order.created", Data: json.RawMessage(`{"order":42}`)}
	body, err := cloudevent.Encode(sent)
	if err != nil {
		t.Fatal(err)
	}

	got, err := cloudevent.Decode[msg](body)

	if err != nil || !reflect.DeepEqual(got.Value, sent) {
		t.Errorf("Decode() value = %+v, %v, want %+v", got.Value, err, sent)
	}
}

func TestDecode_NoData_NilData(t *testing.T) {
	got, err := cloudevent.Decode[msg]([]byte(`{"specversion":"1.0","id":"e-1","source":"/orders","type":"t"}`))

	want := cloudevent.Event{ID: "e-1", Source: "/orders", Type: "t"}
	if err != nil || !reflect.DeepEqual(got.Value, want) {
		t.Errorf("Decode() value = %+v, %v, want %+v", got.Value, err, want)
	}
}

func TestDecode_NullData_NullKept(t *testing.T) {
	got, err := cloudevent.Decode[msg]([]byte(`{"specversion":"1.0","id":"e-1","source":"/orders","type":"t","data":null}`))

	want := cloudevent.Event{ID: "e-1", Source: "/orders", Type: "t", Data: json.RawMessage(`null`)}
	if err != nil || !reflect.DeepEqual(got.Value, want) {
		t.Errorf("Decode() value = %+v, %v, want %+v", got.Value, err, want)
	}
}

func TestDecode_XMLContentType_DataIsJSONString(t *testing.T) {
	got, err := cloudevent.Decode[msg]([]byte(
		`{"specversion":"1.0","id":"e-1","source":"/orders","type":"t","datacontenttype":"application/xml","data":"<much wow=\"xml\"/>"}`,
	))

	want := cloudevent.Event{ID: "e-1", Source: "/orders", Type: "t", DataContentType: "application/xml", Data: json.RawMessage(`"<much wow=\"xml\"/>"`)}
	if err != nil || !reflect.DeepEqual(got.Value, want) {
		t.Errorf("Decode() value = %+v, %v, want %+v", got.Value, err, want)
	}
}

func TestDecode_NullOptionalAttributes_Unset(t *testing.T) {
	got, err := cloudevent.Decode[msg]([]byte(
		`{"specversion":"1.0","id":"e-1","source":"/orders","type":"t","datacontenttype":null,"data_base64":null,"data":1}`,
	))

	want := cloudevent.Event{ID: "e-1", Source: "/orders", Type: "t", Data: json.RawMessage(`1`)}
	if err != nil || !reflect.DeepEqual(got.Value, want) {
		t.Errorf("Decode() value = %+v, %v, want %+v", got.Value, err, want)
	}
}

func TestDecode_RequiredAttributeAbsent_Invalid(t *testing.T) {
	cases := map[string]string{
		"gobworker: invalid message: CloudEvent has no id":     `{"specversion":"1.0","source":"/orders","type":"t"}`,
		"gobworker: invalid message: CloudEvent has no source": `{"specversion":"1.0","id":"e-1","type":"t"}`,
		"gobworker: invalid message: CloudEvent has no type":   `{"specversion":"1.0","id":"e-1","source":"/orders"}`,
	}
	for want, body := range cases {
		t.Run(want, func(t *testing.T) {
			_, err := cloudevent.Decode[msg]([]byte(body))

			if !errors.Is(err, worker.ErrInvalid) || err.Error() != want {
				t.Errorf("Decode() error = %v, want %s", err, want)
			}
		})
	}
}

func TestDecode_RequiredAttributeNull_Invalid(t *testing.T) {
	_, err := cloudevent.Decode[msg]([]byte(`{"specversion":"1.0","id":null,"source":"/orders","type":"t"}`))

	if want := "gobworker: invalid message: CloudEvent has no id"; !errors.Is(err, worker.ErrInvalid) || err.Error() != want {
		t.Errorf("Decode() error = %v, want %s", err, want)
	}
}

func TestDecode_RequiredAttributeEmpty_Invalid(t *testing.T) {
	_, err := cloudevent.Decode[msg]([]byte(`{"specversion":"1.0","id":"e-1","source":"","type":"t"}`))

	if want := "gobworker: invalid message: CloudEvent has no source"; !errors.Is(err, worker.ErrInvalid) || err.Error() != want {
		t.Errorf("Decode() error = %v, want %s", err, want)
	}
}

func TestDecode_AttributeNotString_Invalid(t *testing.T) {
	cases := map[string]string{
		"gobworker: invalid message: CloudEvent attribute id is not a string":              `{"specversion":"1.0","id":42,"source":"/orders","type":"t"}`,
		"gobworker: invalid message: CloudEvent attribute datacontenttype is not a string": `{"specversion":"1.0","id":"e-1","source":"/orders","type":"t","datacontenttype":{}}`,
	}
	for want, body := range cases {
		t.Run(want, func(t *testing.T) {
			_, err := cloudevent.Decode[msg]([]byte(body))

			if !errors.Is(err, worker.ErrInvalid) || err.Error() != want {
				t.Errorf("Decode() error = %v, want %s", err, want)
			}
		})
	}
}

func TestDecode_AttributeNameInUpperCase_NotRead(t *testing.T) {
	_, err := cloudevent.Decode[msg]([]byte(`{"specversion":"1.0","ID":"e-1","source":"/orders","type":"t"}`))

	if want := "gobworker: invalid message: CloudEvent has no id"; !errors.Is(err, worker.ErrInvalid) || err.Error() != want {
		t.Errorf("Decode() error = %v, want %s", err, want)
	}
}

func TestDecode_InvalidEvent_EnvelopeKeepsIDAndType(t *testing.T) {
	got, err := cloudevent.Decode[msg]([]byte(`{"specversion":"1.0","id":"e-1","type":"com.example.order.created","data":{}}`))

	want := worker.Envelope[msg]{ID: "e-1", Type: "com.example.order.created"}
	if !errors.Is(err, worker.ErrInvalid) || !reflect.DeepEqual(got, want) {
		t.Errorf("Decode() = %+v, %v, want %+v and ErrInvalid", got, err, want)
	}
}

// With raw message delivery off, Amazon SNS wraps the published body in a notification like this.
func TestDecode_SNSNotification_Unreadable(t *testing.T) {
	_, err := cloudevent.Decode[msg]([]byte(`{
		"Type" : "Notification",
		"MessageId" : "63a3f6b6-d533-4a47-aef9-fcf5cf758c76",
		"TopicArn" : "arn:aws:sns:us-west-2:123456789012:MyTopic",
		"Message" : "{\"specversion\":\"1.0\",\"id\":\"e-1\",\"source\":\"/orders\",\"type\":\"t\"}",
		"Timestamp" : "2012-03-29T05:12:16.901Z",
		"SignatureVersion" : "1",
		"Signature" : "EXAMPLE",
		"SigningCertURL" : "https://sns.us-west-2.amazonaws.com/SimpleNotificationService-f3ecfb7224c7233fe7bb5f59f96de52f.pem",
		"UnsubscribeURL" : "https://sns.us-west-2.amazonaws.com/?Action=Unsubscribe"
	}`))

	want := "gobworker: unreadable message: body has no CloudEvents specversion"
	if !errors.Is(err, worker.ErrUnreadable) || errors.Is(err, worker.ErrInvalid) || err.Error() != want {
		t.Errorf("Decode() error = %v, want %s", err, want)
	}
}

func TestDecode_NoSpecVersion_Unreadable(t *testing.T) {
	cases := map[string]string{
		"absent":       `{"id":"e-1","source":"/orders","type":"t"}`,
		"null":         `{"specversion":null,"id":"e-1","source":"/orders","type":"t"}`,
		"empty":        `{"specversion":"","id":"e-1","source":"/orders","type":"t"}`,
		"not a string": `{"specversion":1.0,"id":"e-1","source":"/orders","type":"t"}`,
		"in uppercase": `{"SpecVersion":"1.0","id":"e-1","source":"/orders","type":"t"}`,
		"job body":     `{"tenant":"t-1","kind":"import","payload":{}}`,
		"empty object": `{}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := cloudevent.Decode[msg]([]byte(body))

			want := "gobworker: unreadable message: body has no CloudEvents specversion"
			if !errors.Is(err, worker.ErrUnreadable) || errors.Is(err, worker.ErrInvalid) || err.Error() != want {
				t.Errorf("Decode() error = %v, want %s", err, want)
			}
		})
	}
}

func TestDecode_BodyNotJSONObject_Unreadable(t *testing.T) {
	cases := map[string]string{
		"text":           `order 42 created`,
		"truncated":      `{"specversion":"1.0","id":"e-1"`,
		"batch of event": `[{"specversion":"1.0","id":"e-1","source":"/orders","type":"t"}]`,
		"string":         `"e-1"`,
		"null":           `null`,
		"empty":          ``,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := cloudevent.Decode[msg]([]byte(body))

			if !errors.Is(err, worker.ErrUnreadable) || errors.Is(err, worker.ErrInvalid) || !reflect.DeepEqual(got, worker.Envelope[msg]{}) {
				t.Errorf("Decode() = %+v, %v, want an empty envelope and ErrUnreadable", got, err)
			}
		})
	}
}

func TestDecode_OtherSpecVersion_Unreadable(t *testing.T) {
	_, err := cloudevent.Decode[msg]([]byte(`{"specversion":"0.3","id":"e-1","source":"/orders","type":"t"}`))

	want := `gobworker: unreadable message: CloudEvents specversion "0.3", not "1.0"`
	if !errors.Is(err, worker.ErrUnreadable) || err.Error() != want {
		t.Errorf("Decode() error = %v, want %s", err, want)
	}
}

func TestDecode_BinaryData_Unreadable(t *testing.T) {
	_, err := cloudevent.Decode[msg]([]byte(`{"specversion":"1.0","id":"e-1","source":"/orders","type":"t","data_base64":"Zm9vYg=="}`))

	want := "gobworker: unreadable message: CloudEvent has binary data (data_base64)"
	if !errors.Is(err, worker.ErrUnreadable) || err.Error() != want {
		t.Errorf("Decode() error = %v, want %s", err, want)
	}
}

func TestDecode_DataAndBinaryData_Invalid(t *testing.T) {
	_, err := cloudevent.Decode[msg]([]byte(`{"specversion":"1.0","id":"e-1","source":"/orders","type":"t","data":1,"data_base64":"Zm9vYg=="}`))

	want := "gobworker: invalid message: CloudEvent has both data and data_base64"
	if !errors.Is(err, worker.ErrInvalid) || err.Error() != want {
		t.Errorf("Decode() error = %v, want %s", err, want)
	}
}

func TestEvent_SourceAndID_IdentifyItForEventKey(t *testing.T) {
	got, ok, err := worker.EventKey(cloudevent.Event{ID: "order-42-created", Source: "/orders", Type: "com.example.order.created"}, "billing")

	if want := "b83485e4efc924495af1e2d973438aae6dce0303553d26a9714fc6184e2dc376"; err != nil || !ok || got != want {
		t.Errorf("EventKey() = %s, %v, %v, want %s", got, ok, err, want)
	}
}
