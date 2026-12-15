package xrcelite

import "github.com/infin-robotics/xrce-go"

// objects holds the entities of the current session by object ID. Each entry
// is the creation request that produced it.
type objects map[uint16]*xrce.Entity

// create applies DDS-XRCE reuse and replace semantics. A refused request
// leaves any existing object in place. A replacement calls gone, if not
// nil, as remove does.
func (o objects) create(id uint16, e *xrce.Entity, gone func(uint16, *xrce.Entity)) (xrce.Status, Reason) {
	if e.Invalid {
		return xrce.InvalidData, ReasonInvalid
	}
	if old, ok := o[id]; ok {
		switch {
		case e.Reuse && old.Matches(e):
			return xrce.OKMatched, 0
		case !e.Replace && e.Reuse:
			return xrce.Mismatch, ReasonMismatch
		case !e.Replace:
			return xrce.AlreadyExists, ReasonExists
		}
	}
	if status, reason := o.check(e); status != xrce.OK {
		return status, reason
	}
	o.remove(id, gone)
	o[id] = e
	return xrce.OK, 0
}

// check accepts the entities a receive-only agent can honour. Names are read
// only from binary representations, and there are no reference profiles.
func (o objects) check(e *xrce.Entity) (xrce.Status, Reason) {
	if e.Format == xrce.Reference {
		return xrce.UnknownReference, ReasonRepresentation
	}
	switch e.Kind {
	case xrce.Participant:
		return xrce.OK, 0
	case xrce.Publisher, xrce.Subscriber, xrce.Replier:
		return o.require(e.Parent, xrce.Participant)
	case xrce.Topic:
		if e.Format != xrce.Binary {
			return xrce.Incompatible, ReasonRepresentation
		}
		return o.require(e.Parent, xrce.Participant)
	case xrce.DataWriter, xrce.DataReader:
		if e.Format != xrce.Binary {
			return xrce.Incompatible, ReasonRepresentation
		}
		parent := byte(xrce.Publisher)
		if e.Kind == xrce.DataReader {
			parent = xrce.Subscriber
		}
		if status, reason := o.require(e.Parent, parent); status != xrce.OK {
			return status, reason
		}
		return o.require(e.TopicID, xrce.Topic)
	}
	// A requester expects replies, which this agent never sends.
	return xrce.Incompatible, ReasonUnsupported
}

func (o objects) require(id uint16, kind byte) (xrce.Status, Reason) {
	if e, ok := o[id]; ok && e.Kind == kind {
		return xrce.OK, 0
	}
	return xrce.UnknownReference, ReasonReference
}

// remove deletes an object and everything created from it, so no writer
// outlives the topic it was created for. It calls gone, if not nil, for
// each deleted object, the requested one first.
func (o objects) remove(id uint16, gone func(uint16, *xrce.Entity)) bool {
	old, ok := o[id]
	if !ok {
		return false
	}
	delete(o, id)
	if gone != nil {
		gone(id, old)
	}
	for child, e := range o {
		uses := e.Kind != xrce.Participant && e.Parent == id ||
			(e.Kind == xrce.DataWriter || e.Kind == xrce.DataReader) && e.TopicID == id
		if uses {
			o.remove(child, gone)
		}
	}
	return true
}
