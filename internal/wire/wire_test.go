package wire

import (
	"encoding/json"
	"testing"
)

func TestCryptoRoundtrip(t *testing.T) {
	key := []byte("community-key")
	plain := []byte(`{"t":"offer","from":"a","to":"b","payload":"x"}`)
	enc, err := Encrypt(plain, key)
	if err != nil {
		t.Fatal(err)
	}
	if string(enc) == string(plain) {
		t.Fatal("ciphertext equals plaintext")
	}
	dec, err := Decrypt(enc, key)
	if err != nil {
		t.Fatal(err)
	}
	if string(dec) != string(plain) {
		t.Fatalf("got %q, want %q", dec, plain)
	}
}

func TestCryptoWrongKey(t *testing.T) {
	enc, _ := Encrypt([]byte("secret"), []byte("right"))
	if _, err := Decrypt(enc, []byte("wrong")); err == nil {
		t.Fatal("decryption with wrong key unexpectedly succeeded")
	}
}

func TestEnvelope(t *testing.T) {
	e := Envelope{Type: TypeOffer, From: "a", To: "b", Payload: []byte("sdp")}
	b, err := e.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	got, err := UnmarshalEnvelope(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.Type != e.Type || got.From != e.From || got.To != e.To || string(got.Payload) != string(e.Payload) {
		t.Fatalf("got %+v, want %+v", got, e)
	}
}

func TestControlDetection(t *testing.T) {
	control, _ := json.Marshal(Control{Type: CtrlHello, ID: "x"})
	if !IsControl(control) {
		t.Fatal("control frame not detected")
	}
	env, _ := json.Marshal(Envelope{Type: TypeOffer, From: "a", To: "b"})
	if IsControl(env) {
		t.Fatal("envelope misdetected as control")
	}
	if IsControl([]byte(`{"t":"bogus"}`)) {
		t.Fatal("unknown type misdetected as control")
	}
	if IsControl([]byte("not json")) {
		t.Fatal("garbage misdetected as control")
	}
}
