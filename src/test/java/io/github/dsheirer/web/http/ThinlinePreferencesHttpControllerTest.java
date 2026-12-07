package io.github.dsheirer.web.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.github.dsheirer.preference.UserPreferences;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;

/**
 * The web client only treats a reply as confirmed when it carries VCE's {"data": ...} envelope.
 */
class ThinlinePreferencesHttpControllerTest
{
    @Test
    void settingsAndErrorsUseTheSharedEnvelope() throws Exception
    {
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        server.createContext(ThinlinePreferencesHttpController.PATH,
            new ThinlinePreferencesHttpController(new UserPreferences()).settingsHandler());
        server.start();

        try
        {
            URI uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort() +
                ThinlinePreferencesHttpController.PATH);
            HttpClient client = HttpClient.newHttpClient();
            ObjectMapper mapper = new ObjectMapper();

            HttpResponse<String> settings = client.send(HttpRequest.newBuilder(uri).GET().build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(200, settings.statusCode());
            JsonNode data = mapper.readTree(settings.body()).path("data").path("settings");
            assertTrue(data.has("enabled"));
            assertTrue(data.has("remote_desktop"));

            HttpResponse<String> invalid = client.send(HttpRequest.newBuilder(uri)
                    .PUT(HttpRequest.BodyPublishers.ofString("{\"settings\":{\"remote_desktop\":\"yes\"}}")).build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(400, invalid.statusCode());
            assertEquals("remote_desktop must be true or false",
                mapper.readTree(invalid.body()).path("error").path("message").asText());
        }
        finally
        {
            server.stop(0);
        }
    }
}
