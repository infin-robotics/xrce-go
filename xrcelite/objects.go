package xrcelite

import "github.com/infin-robotics/xrce-go"

// objects holds the entities of the current session by object ID. Each entry
// is the creation request that produced it.
type objects map[uint16]*xrce.Entity

// create applies DDS-XRCE reuse and replace semantics. A refused request
// leaves any existing object in place.
func (o objects) create(id uint16, e *xrce.Entity) xrce.Status {
	if old, ok := o[id]; ok {
		same := old.Format == e.Format && old.Parent == e.Parent && old.Domain == e.Domain &&
			string(old.Representation) == string(e.Representation)
		switch {
		case e.Reuse && same:
			return xrce.OKMatched
		case !e.Replace && e.Reuse:
			return xrce.Mismatch
		case !e.Replace:
			return xrce.AlreadyExists
		}
	}
	if status := o.check(e); status != xrce.OK {
		return status
	}
	o.remove(id)
	o[id] = e
	return xrce.OK
}

// check accepts the entities a receive-only agent can honour. Names are read
// only from binary representations, and there are no reference profiles.
func (o objects) check(e *xrce.Entity) xrce.Status {
	if e.Format == xrce.Reference {
		return xrce.UnknownReference
	}
	switch e.Kind {
	case xrce.Participant:
		return xrce.OK
	case xrce.Publisher, xrce.Subscriber, xrce.Replier:
		return o.require(e.Parent, xrce.Participant)
	case xrce.Topic:
		if e.Format != xrce.Binary {
			return xrce.Incompatible
		}
		return o.require(e.Parent, xrce.Participant)
	case xrce.DataWriter, xrce.DataReader:
		if e.Format != xrce.Binary {
			return xrce.Incompatible
		}
		parent := byte(xrce.Publisher)
		if e.Kind == xrce.DataReader {
			parent = xrce.Subscriber
		}
		if status := o.require(e.Parent, parent); status != xrce.OK {
			return status
		}
		return o.require(e.TopicID, xrce.Topic)
	}
	// A requester expects replies, which this agent never sends.
	return xrce.Incompatible
}

func (o objects) require(id uint16, kind byte) xrce.Status {
	if e, ok := o[id]; ok && e.Kind == kind {
		return xrce.OK
	}
	return xrce.UnknownReference
}

// remove deletes an object and everything created from it, so no writer
// outlives the topic it was created for.
func (o objects) remove(id uint16) bool {
	if _, ok := o[id]; !ok {
		return false
	}
	delete(o, id)
	for child, e := range o {
		uses := e.Kind != xrce.Participant && e.Parent == id ||
			(e.Kind == xrce.DataWriter || e.Kind == xrce.DataReader) && e.TopicID == id
		if uses {
			o.remove(child)
		}
	}
	return true
}
