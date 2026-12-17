package com.rtm.streams;

import java.math.BigDecimal;
import java.util.UUID;

public record WindowAggregate(
        long count,
        BigDecimal totalAmount,
        UUID lastTransactionId
) {
    public static WindowAggregate empty() {
        return new WindowAggregate(0L, BigDecimal.ZERO, null);
    }

    public WindowAggregate add(TransactionCdc tx) {
        return new WindowAggregate(
                count + 1,
                totalAmount.add(tx.amount()),
                tx.id()
        );
    }
}
