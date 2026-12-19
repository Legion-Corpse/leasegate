// Demo agent: general tools, plus card charges up to $50.
permit (principal == Agent::"demo-agent", action == Action::"call", resource)
when { resource in [Tool::"echo", Tool::"add", Tool::"search", Tool::"slow_echo", Tool::"fail"] };

permit (
  principal == Agent::"demo-agent",
  action == Action::"call",
  resource == Tool::"charge_card"
) when {
  context.args has amount_cents &&
  context.args.amount_cents >= 0 &&
  context.args.amount_cents <= 5000
};

// Bench agent: everything the mock server offers.
permit (principal == Agent::"bench-agent", action == Action::"call", resource);

// No single call may cost more than $0.50, whoever asks.
forbid (principal, action, resource) when { context.cost_micros > 500000 };
