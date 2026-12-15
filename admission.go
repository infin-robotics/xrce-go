package xrce

// Property is one entry of a CLIENT_Representation PropertySeq.
type Property struct{ Name, Value string }

// Admission is a CREATE_CLIENT that carries properties (DDS-XRCE 1.0
// §7.8.2.1). Properties may hold authentication tokens or client options,
// such as the Micro XRCE-DDS "uxr_sm" (shared memory) and "uxr_hl" (hard
// liveliness check), so the session does not accept the client on its own.
// The session is unchanged until the driver answers with [Session.Admit].
// Requests that would be refused anyway, for a bad cookie, version or MTU,
// or for another key while a session is active, are answered directly.
type Admission struct {
	Client     Client // proposed key, session ID and MTU
	Vendor     [2]byte
	Properties []Property

	ticket *ticket
}

// ticket is shared by copies of an Admission so it is answered once.
type ticket struct{ session *Session }

// Admit answers an [Admission] from this session. OK accepts the client
// exactly as for a CREATE_CLIENT without properties: a new session starts
// unless the same key and session ID are already active. Any other result
// is sent to the client and leaves the session unchanged. The session
// rules are checked again, so a consent that arrives after another
// client's session started is sent as Denied. Each Admission can be
// answered once; other uses return ErrRequest.
func (s *Session) Admit(a *Admission, result Status) (Batch, error) {
	if a == nil || a.ticket == nil || a.ticket.session != s {
		return Batch{}, ErrRequest
	}
	a.ticket.session = nil
	cause := NoCause
	if result != OK {
		cause = CauseDriver
	} else if s.client != nil && s.client.Key != a.Client.Key {
		result, cause = Denied, CauseClient
	}
	// Only major version 1 reaches consent.
	if result != OK {
		return reply(agentStatus(a.Client, result)).handshake(a.Client, 1, result, cause), nil
	}
	return s.accept(a.Client).handshake(a.Client, 1, OK, NoCause), nil
}

// clientRequest is a decoded CLIENT_Representation.
type clientRequest struct {
	Admission
	cookie bool
	major  byte
}

// parseClient decodes the CREATE_CLIENT payload as sent by Micro XRCE-DDS:
// cookie, version, vendor ID, client key, session ID, optional properties
// and finally an optional MTU, a vendor extension. The 1.0 text of
// §8.3.5.1 omits client_timestamp, unlike §7.8.2.1; clients send none.
//
// Micro XRCE-DDS Client 2.4 always declares a 16-octet payload, even when
// it appends properties. Such a submessage continues to the end of the
// datagram, which whole holds, and always ends with the MTU. Since a
// payload with properties needs at least 20 octets, this cannot be
// confused with a correctly framed one.
func parseClient(m submessage, whole []byte) (clientRequest, error) {
	p := m.data
	if len(p) < 14 || p[13] > 1 {
		return clientRequest{}, ErrMalformed
	}
	micro := p[13] == 1 && len(p) == 16
	if micro {
		p = whole
	} else if len(whole) > (len(p)+3)&^3 {
		return clientRequest{}, ErrMalformed // trailing submessage
	}
	r := clientRequest{cookie: string(p[:4]) == "XRCE", major: p[4]}
	r.Client = Client{Key: big.Uint32(p[8:]), ID: p[12]}
	r.Vendor = [2]byte{p[6], p[7]}
	c := cdr{b: p, order: m.order(), pos: 14}
	if p[13] == 1 {
		n := c.u32()
		r.Properties = []Property{}
		for i := uint32(0); i < n && c.pos <= len(c.b); i++ {
			name := c.text()
			r.Properties = append(r.Properties, Property{name, c.text()})
		}
	}
	if micro || c.pos < len(c.b) {
		r.Client.MTU = c.u16() // always present in the Micro XRCE-DDS form
	}
	if !c.done() {
		return clientRequest{}, ErrMalformed
	}
	if len(r.Properties) > 0 {
		r.ticket = &ticket{}
	}
	return r, nil
}
