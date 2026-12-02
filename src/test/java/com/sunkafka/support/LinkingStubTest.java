package com.sunkafka.support;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The delivery checker orders link calls by their position in the stub's journal, so that position must be the arrival order. */
class LinkingStubTest {

    @Test
    void callsSentOneAfterAnotherAreListedInTheOrderTheyWereSentEvenWhenSentVeryFast() throws Exception {
        LinkingStub.reset();
        var client = HttpClient.newHttpClient();
        List<String> sent = new ArrayList<>();
        for (int i = 0; i < 400; i++) {
            String id = "order-" + i;
            sent.add(id);
            var request = HttpRequest.newBuilder(URI.create(LinkingStub.baseUrl() + "/links"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"orderId\":\"" + id + "\"}")).build();
            client.send(request, HttpResponse.BodyHandlers.discarding());
        }

        List<String> seen = new ArrayList<>();
        for (var call : LinkingStub.allCallsInArrivalOrder()) {
            seen.add(call.getBodyAsString().replaceAll(".*\"orderId\":\"([^\"]+)\".*", "$1"));
        }

        assertThat(seen).containsExactlyElementsOf(sent);
    }
}
