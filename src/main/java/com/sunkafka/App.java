package com.sunkafka;

import com.sunkafka.config.AppConfig;
import java.util.concurrent.CountDownLatch;

/** Entry point: {@code mvn compile exec:java}. Settings come from environment variables (see AppConfig). */
public final class App {

    private App() {
    }

    public static void main(String[] args) throws InterruptedException {
        Application application = Application.start(AppConfig.fromEnv());
        Runtime.getRuntime().addShutdownHook(new Thread(application::close, "shutdown"));
        new CountDownLatch(1).await();   // run until the process is stopped
    }
}
