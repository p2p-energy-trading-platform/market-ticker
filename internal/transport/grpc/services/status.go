package services

import transportgrpc "market-ticker-service/internal/transport/grpc"

func toStatus(err error) error {
	return transportgrpc.ToGRPCError(err)
}
