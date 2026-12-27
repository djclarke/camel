/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.camel.example.jpa.eclipselink;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.NamedQuery;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Version;

import org.apache.camel.component.jpa.Consumed;

@Entity
@NamedQuery(name = "PurchaseOrder.findNew",
            query = "SELECT o FROM PurchaseOrder o"
                    + " WHERE o.status = org.apache.camel.example.jpa.eclipselink.OrderStatus.NEW ORDER BY o.id")
@NamedQuery(name = "PurchaseOrder.totalsByCustomer",
            query = "SELECT NEW org.apache.camel.example.jpa.eclipselink.CustomerTotal(o.customer, COUNT(o), SUM(o.total))"
                    + " FROM PurchaseOrder o"
                    + " WHERE o.status = org.apache.camel.example.jpa.eclipselink.OrderStatus.PROCESSED"
                    + " GROUP BY o.customer ORDER BY o.customer")
public class PurchaseOrder {

    @Id
    @GeneratedValue
    private Long id;
    // needed by the OPTIMISTIC and the FORCE_INCREMENT lock modes
    @Version
    private long version;
    private String customer;
    @Column(precision = 12, scale = 2)
    private BigDecimal total;
    @Enumerated(EnumType.STRING)
    private OrderStatus status = OrderStatus.NEW;
    @OneToMany(cascade = CascadeType.ALL, orphanRemoval = true)
    @JoinColumn(name = "ORDER_ID")
    private List<OrderLine> lines = new ArrayList<>();

    /**
     * Camel calls this after it has routed the order successfully, in the transaction of the poll.
     */
    @Consumed
    public void markProcessed() {
        status = OrderStatus.PROCESSED;
    }

    public Long getId() {
        return id;
    }

    public long getVersion() {
        return version;
    }

    public String getCustomer() {
        return customer;
    }

    public void setCustomer(String customer) {
        this.customer = customer;
    }

    public BigDecimal getTotal() {
        return total;
    }

    public void setTotal(BigDecimal total) {
        this.total = total;
    }

    public OrderStatus getStatus() {
        return status;
    }

    public List<OrderLine> getLines() {
        return lines;
    }

    public void setLines(List<OrderLine> lines) {
        this.lines = lines;
    }
}
