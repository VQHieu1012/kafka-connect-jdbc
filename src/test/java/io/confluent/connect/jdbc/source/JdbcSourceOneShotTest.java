/*
 * Copyright 2018 Confluent Inc.
 *
 * Licensed under the Confluent Community License (the "License"); you may not use
 * this file except in compliance with the License.  You may obtain a copy of the
 * License at
 *
 * http://www.confluent.io/confluent-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OF ANY KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations under the License.
 */

package io.confluent.connect.jdbc.source;

import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class JdbcSourceOneShotTest extends JdbcSourceTaskTestBase {
  private HttpServer server;
  private final ConcurrentLinkedQueue<String> requests = new ConcurrentLinkedQueue<>();

  @Before
  public void startServer() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", exchange -> {
      requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
      exchange.sendResponseHeaders(202, -1);
      exchange.close();
    });
    server.start();
    task = new JdbcSourceTask() {
      @Override
      String connectUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
      }
    };
  }

  @After
  public void cleanup() {
    server.stop(0);
    task.stop();
  }

  private void startOnce() throws Exception {
    Map<String, String> props = twoTableConfig();
    props.put("name", "my source");
    props.put("poll.interval.ms", "-1");
    props.put("poll.linger.ms", "10");
    props.put("batch.max.rows", "1");
    task.start(props);
  }

  @Test(timeout = 15000)
  public void waitsForBothTablesAndLastCallback() throws Exception {
    db.createTable(SINGLE_TABLE_NAME, "id", "INT NOT NULL");
    db.createTable(SECOND_TABLE_NAME, "id", "INT NOT NULL");
    db.insert(SINGLE_TABLE_NAME, "id", 1);
    db.insert(SECOND_TABLE_NAME, "id", 2);
    startOnce();
    List<SourceRecord> rows = new ArrayList<>();
    while (rows.size() < 2) {
      rows.addAll(task.poll());
    }
    assertEquals(2, rows.size());
    assertTrue(!rows.get(0).topic().equals(rows.get(1).topic()));
    task.commitRecord(rows.get(0), null);
    assertTrue(task.poll().isEmpty());
    assertTrue(requests.isEmpty());
    task.commitRecord(rows.get(1), null);
    awaitStop();
  }

  @Test(timeout = 15000)
  public void stopsAfterEmptyResults() throws Exception {
    db.createTable(SINGLE_TABLE_NAME, "id", "INT NOT NULL");
    db.createTable(SECOND_TABLE_NAME, "id", "INT NOT NULL");
    startOnce();
    awaitStop();
  }

  private void awaitStop() throws Exception {
    while (requests.isEmpty()) {
      assertTrue(task.poll().isEmpty());
    }
    assertTrue(task.poll().isEmpty());
    assertEquals(1, requests.size());
    assertEquals("PUT /connectors/my%20source/stop", requests.peek());
  }
}
