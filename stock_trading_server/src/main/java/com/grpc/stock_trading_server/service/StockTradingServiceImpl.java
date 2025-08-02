package com.grpc.stock_trading_server.service;


import com.grpc.stock_trading_server.model.Stock;
import com.grpc.stock_trading_server.repository.StockRepository;
import com.service.grpc.*;
import io.grpc.stub.StreamObserver;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.grpc.server.service.GrpcService;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Random;
import java.util.concurrent.TimeUnit;

@GrpcService

public class StockTradingServiceImpl extends com.service.grpc.StockTradingServiceGrpc.StockTradingServiceImplBase {

    @Autowired
    private StockRepository stockRepository;



    @Override
    public void getStockPrice(StockRequest request, StreamObserver<StockResponse> responseObserver) {

        String stockSymbol=request.getStockSymbol();
        Stock stock=stockRepository.findByStockSymbol(stockSymbol);
        StockResponse stockResponse=StockResponse.newBuilder()
                .setStockSymbol(stock.getStockSymbol())
                .setPrice(stock.getPrice())
                .setTimestamp(stock.getLastUpdated().toString())
                .build();
        responseObserver.onNext(stockResponse);
        responseObserver.onCompleted();
    }

    @Override
    public void subscribeStockPrice(StockRequest request, StreamObserver<StockResponse> responseObserver) {
        String symbol=request.getStockSymbol();
        try{
            for(int i=0;i<=10;i++){
                StockResponse stockResponse=StockResponse.newBuilder()
                        .setStockSymbol(symbol)
                        .setPrice(new Random().nextDouble(200))
                        .setTimestamp(Instant.now().toString())
                        .build();
                responseObserver.onNext(stockResponse);
                TimeUnit.SECONDS.sleep(1);
            }
        } catch (Exception e) {
            responseObserver.onError(e);
        }
        responseObserver.onCompleted();

    }

    @Override
    public StreamObserver<StockOrder> bulkStockOrder(StreamObserver<OrderSummary> responseObserver) {
        return new StreamObserver<StockOrder>() {
            private int totalOrders=0;
            private double totalAmount=0;
            private int successCount=0;
            @Override
            public void onNext(StockOrder stockOrder) {
                totalOrders++;
                totalAmount+=stockOrder.getPrice()*stockOrder.getQuantity();
                successCount++;
                System.out.println("Order received: "+ stockOrder);
            }

            @Override
            public void onError(Throwable throwable) {
                System.out.println(throwable.getMessage());
            }

            @Override
            public void onCompleted() {
               OrderSummary summary= OrderSummary.newBuilder()
                        .setTotalOrder(totalOrders)
                        .setSuccessCount(successCount)
                        .setTotalAmount(totalAmount)
                        .build();
               responseObserver.onNext(summary);
               responseObserver.onCompleted();
            }
        };
    }

    @Override
    public StreamObserver<StockOrder> liveTrading(StreamObserver<TradeStatus> responseObserver) {
        return new StreamObserver<StockOrder>() {
            @Override
            public void onNext(StockOrder stockOrder) {
                System.out.println("Order received"+stockOrder);
                String status="EXECUTED";
                String message="Order placed successfully";
                if(stockOrder.getQuantity()<=0){
                    status ="FAILED";
                    message="Invalid Quantity";
                }
                TradeStatus tradeStatus= TradeStatus.newBuilder()
                        .setOrderId(stockOrder.getOrder())
                        .setMessage(message)
                        .setStatus(status)
                        .setTimestamp(LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME))
                        .build();
                responseObserver.onNext(tradeStatus);
            }

            @Override
            public void onError(Throwable throwable) {
                System.out.println(throwable.getMessage());
            }

            @Override
            public void onCompleted() {
                responseObserver.onCompleted();
            }
        };
    }
}
