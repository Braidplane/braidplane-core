package workflowusesvc

// Update NoticeVersion when the terms change. Render this alongside Scope,
// Authorizer and the proposed expiry, before accepting a decision.
const NoticeText = `This decision covers the listed sources and the results this workflow derives from them.
Only the named members and machine clients qualify. Joining a team later gives no access.
Group recipients are unsupported. Each recipient still needs current Braidplane permissions.

Disconnecting the source stops new access through that connection. Withdrawing approval blocks future use under this decision.
Neither action erases saved copies. Braidplane removes expired history and replay checkpoints during scheduled cleanup.
The destination operator controls deletion after delivery. Contact that operator to remove delivered copies.`
