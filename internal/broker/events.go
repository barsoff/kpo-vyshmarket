package broker

const (
	Requested = "payment.requested"
	Completed = "payment.completed"

	Success           = "success"
	NoAccount         = "no_account"
	InsufficientFunds = "insufficient_funds"
)

type PaymentRequest struct {
	MessageID string `json:"message_id"`
	OrderID   int64  `json:"order_id"`
	UserID    int64  `json:"user_id"`
	Amount    int64  `json:"amount"`
}

type PaymentResult struct {
	MessageID string `json:"message_id"`
	OrderID   int64  `json:"order_id"`
	Result    string `json:"result"`
}
