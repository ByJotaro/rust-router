// Dumps the uTLS ClientHello produced by ai-router's cliHelloSpec(), so the
// shaped-rustls hello can be diffed against the Go oracle bytes.
package main

import (
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"time"

	utls "github.com/refraction-networking/utls"
)

// Same spec as D:/src/ai-router/internal/route/transport_cli.go cliHelloSpec().
func cliHelloSpec() *utls.ClientHelloSpec {
	return &utls.ClientHelloSpec{
		CipherSuites: []uint16{4865, 4866, 4867, 49195, 49199, 49196, 49200, 52393,
			52392, 49161, 49171, 49162, 49172, 156, 157, 47, 53},
		CompressionMethods: []uint8{0},
		Extensions: []utls.TLSExtension{
			&utls.SNIExtension{},
			&utls.ExtendedMasterSecretExtension{},
			&utls.RenegotiationInfoExtension{Renegotiation: utls.RenegotiateOnceAsClient},
			&utls.SupportedCurvesExtension{Curves: []utls.CurveID{4588, 29, 23, 24}},
			&utls.SupportedPointsExtension{SupportedPoints: []byte{0}},
			&utls.SessionTicketExtension{},
			&utls.ALPNExtension{AlpnProtocols: []string{"http/1.1"}},
			&utls.StatusRequestExtension{},
			&utls.SignatureAlgorithmsExtension{SupportedSignatureAlgorithms: []utls.SignatureScheme{
				0x0403, 0x0804, 0x0401, 0x0503, 0x0805, 0x0501, 0x0806, 0x0601, 0x0807, 0x0603, 0x0201,
			}},
			&utls.SCTExtension{},
			&utls.KeyShareExtension{KeyShares: []utls.KeyShare{{Group: 4588}, {Group: 29}}},
			&utls.PSKKeyExchangeModesExtension{Modes: []uint8{1}},
			&utls.SupportedVersionsExtension{Versions: []uint16{utls.VersionTLS13, utls.VersionTLS12}},
		},
	}
}

func main() {
	out := "utls-oracle.hex"
	if len(os.Args) > 1 {
		out = os.Args[1]
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	done := make(chan []byte, 1)
	go func() {
		c, aerr := ln.Accept()
		if aerr != nil {
			done <- nil
			return
		}
		defer c.Close()
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		buf := make([]byte, 8192)
		n, _ := c.Read(buf)
		done <- append([]byte(nil), buf[:n]...)
	}()
	raw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		panic(err)
	}
	uc := utls.UClient(raw, &utls.Config{ServerName: "opencode.ai", InsecureSkipVerify: true}, utls.HelloCustom)
	if err := uc.ApplyPreset(cliHelloSpec()); err != nil {
		panic(err)
	}
	if err := uc.Handshake(); err != nil {
		_ = uc.Close()
	}
	_ = uc.Close()
	hello := <-done
	if hello == nil {
		panic("no bytes captured")
	}
	if err := os.WriteFile(out, []byte(hex.EncodeToString(hello)), 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("captured %d bytes -> %s\n", len(hello), out)
}
