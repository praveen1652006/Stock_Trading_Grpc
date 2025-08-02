package com.grpc.stock_trading_client.service;

import com.client.grpc.*;
import io.grpc.stub.StreamObserver;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Service;

@Service
public class StockClientService {

    @GrpcClient("stockService")
    public StockTradingServiceGrpc.StockTradingServiceStub serviceBlockingStub;

    // unary- request-> response
//    public StockResponse getStockPrice(String stockSymbol){
//        StockRequest request=StockRequest.newBuilder()
//                .setStockSymbol(stockSymbol)
//                .build();
//        return serviceBlockingStub.getStockPrice(request);
//    }

    // server streaming
    public void subscribeStockPrice(String symbol){
        StockRequest request=StockRequest.newBuilder()
                .setStockSymbol(symbol)
                .build();
        serviceBlockingStub.subscribeStockPrice(request, new StreamObserver<StockResponse>() {
            @Override
            public void onNext(StockResponse stockResponse) {
                System.out.println("Stock price Update"+stockResponse.getStockSymbol()+"Price"
                +stockResponse.getPrice()
                +"Time"+stockResponse.getTimestamp());
            }

            @Override
            public void onError(Throwable throwable) {
                System.out.println("Error"+throwable.getMessage());
            }

            @Override
            public void onCompleted() {
                System.out.println("Stock Updates are completed");
            }
        });

    }

    //client streaming
    public void placeBulkOrder(){
        StreamObserver<OrderSummary> responseObserver=new StreamObserver<OrderSummary>() {
            @Override
            public void onNext(OrderSummary orderSummary) {
                System.out.println("Order Summary received from Server:");
                System.out.println("Total Orders:"+orderSummary.getTotalOrder());
                System.out.println("Successful Orders:"+orderSummary.getSuccessCount());
                System.out.println("Total Amount: $"+orderSummary.getTotalAmount());
            }

            @Override
            public void onError(Throwable throwable) {
                System.out.println(throwable.getMessage());
            }

            @Override
            public void onCompleted() {
                System.out.println("Stream of Order completed, server is done sending summary");
            }
        };
         StreamObserver<StockOrder> requestObserver=serviceBlockingStub.bulkStockOrder(responseObserver);
         try{
            requestObserver.onNext(StockOrder.newBuilder()
                    .setStockSymbol("GOOGL")
                    .setOrderType("SELL")
                    .setPrice(2700.0)
                    .setQuantity(5)
                    .build());
            requestObserver.onCompleted();
         } catch (Exception e) {
             requestObserver.onError(e);
         }
    }
    public void startTrading() throws InterruptedException {
        StreamObserver<StockOrder> requestObserver=serviceBlockingStub.liveTrading(new StreamObserver<TradeStatus>() {
            @Override
            public void onNext(TradeStatus tradeStatus) {
                System.out.println(tradeStatus);
            }

            @Override
            public void onError(Throwable throwable) {
                System.out.println(throwable.getMessage());
            }

            @Override
            public void onCompleted() {
                System.out.println("Stream completed");
            }
        });
        // send multiple requests from a client though it is a bidirectional streaming
        for(int i=1;i<=10;i++){
           StockOrder stockOrder=StockOrder.newBuilder()
                   .setOrder("Order"+i)
                   .setStockSymbol("APPL")
                   .setQuantity(i*10)
                   .setPrice(150.0+i)
                   .setOrderType("BUY")
                   .build();
           requestObserver.onNext(stockOrder);
           Thread.sleep(1);
        }
        requestObserver.onCompleted();
    }

}
