package v1

import "testing"

func TestSendRequestValidate(t *testing.T) {
	base := SendRequest{
		DeliveryID: "delivery-1",
		TenantID:   "tenant-a",
		Provider:   "sandbox",
		To:         "person@example.test",
		Subject:    "Export ready",
		TextBody:   "Your export is ready.",
	}
	cases := []struct {
		name string
		edit func(*SendRequest)
		want bool
	}{
		{name: "valid", want: true},
		{name: "delivery id required", edit: func(r *SendRequest) { r.DeliveryID = " " }},
		{name: "subject header injection", edit: func(r *SendRequest) { r.Subject = "hello\r\nBcc: bad@example.test" }},
		{name: "unsafe attachment name", edit: func(r *SendRequest) {
			r.Attachments = []Attachment{{Filename: "../x.txt", ContentType: "text/plain", Data: []byte("x")}}
		}},
		{name: "attachment required fields", edit: func(r *SendRequest) { r.Attachments = []Attachment{{ContentType: "text/plain"}} }},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			request := base
			if test.edit != nil {
				test.edit(&request)
			}
			err := request.Validate()
			if got := err == nil; got != test.want {
				t.Fatalf("Validate error = %v, success = %t, want success %t", err, got, test.want)
			}
		})
	}
}

func TestSendRequestValidateAttachmentByteLimit(t *testing.T) {
	request := SendRequest{
		DeliveryID: "delivery-1",
		TenantID:   "tenant-a",
		Provider:   "sandbox",
		To:         "person@example.test",
		Subject:    "Export ready",
		Attachments: []Attachment{{
			Filename: "large.bin", ContentType: "application/octet-stream", Data: make([]byte, MaxAttachmentBytes),
		}},
	}
	if err := request.Validate(); err != nil {
		t.Fatalf("request at attachment limit rejected: %v", err)
	}
	request.Attachments[0].Data = make([]byte, MaxAttachmentBytes+1)
	if err := request.Validate(); err == nil {
		t.Fatal("request exceeding attachment limit accepted")
	}
}
