// Package xrcelite will provide a receive-only DDS-XRCE listener for PX4 over
// UDP.
//
// It is planned to accept the session and entity-creation requests that PX4's
// uxrce_dds_client sends to an agent and to deliver the samples PX4 publishes,
// without a DDS middleware behind it. It will acknowledge data readers PX4
// creates but never write samples back to the vehicle.
//
// The package does not export an API yet.
package xrcelite
