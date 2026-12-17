package com.rtm.service;

import com.rtm.domain.Transaction;
import com.rtm.dto.CreateTransactionRequest;
import com.rtm.dto.TransactionResponse;
import com.rtm.exception.ResourceNotFoundException;
import com.rtm.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class TransactionService {

    private final TransactionRepository transactionRepository;

    @Transactional
    public TransactionResponse create(CreateTransactionRequest request) {
        Transaction tx = new Transaction(
                request.userId(),
                request.amount(),
                request.currency(),
                request.channel()
        );
        return TransactionResponse.from(transactionRepository.save(tx));
    }

    @Transactional(readOnly = true)
    public TransactionResponse getById(UUID id) {
        return transactionRepository.findById(id)
                .map(TransactionResponse::from)
                .orElseThrow(() -> new ResourceNotFoundException("Transaction not found: " + id));
    }

    @Transactional(readOnly = true)
    public List<TransactionResponse> getByUserId(Long userId) {
        return transactionRepository.findByUserIdOrderByCreatedAtDesc(userId).stream()
                .map(TransactionResponse::from)
                .toList();
    }
}
