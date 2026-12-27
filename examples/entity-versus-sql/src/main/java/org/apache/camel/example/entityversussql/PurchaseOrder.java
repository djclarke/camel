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
package org.apache.camel.example.entityversussql;

import java.util.ArrayList;
import java.util.List;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.NamedQuery;
import jakarta.persistence.OneToMany;
import jakarta.persistence.OrderBy;
import jakarta.persistence.QueryHint;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import com.fasterxml.jackson.annotation.JsonManagedReference;
import org.eclipse.persistence.annotations.OptimisticLocking;

/**
 * The root of the order: it owns its lines, and they own their allocations. One version protects all of them, as the
 * lock cascades: a change to a line or to an allocation also checks and increments the version of the order.
 */
@Entity
@Table(name = "PURCHASE_ORDER")
@OptimisticLocking(cascade = true)
@NamedQuery(name = "orders.plain", query = "SELECT o FROM PurchaseOrder o ORDER BY o.id")
@NamedQuery(name = "orders.withCustomer", query = "SELECT o FROM PurchaseOrder o JOIN FETCH o.customer ORDER BY o.id")
@NamedQuery(name = "orders.full", query = "SELECT o FROM PurchaseOrder o ORDER BY o.id",
            hints = {
                    @QueryHint(name = "eclipselink.join-fetch", value = "o.customer"),
                    @QueryHint(name = "eclipselink.batch.type", value = "IN"),
                    @QueryHint(name = "eclipselink.batch", value = "o.lines"),
                    @QueryHint(name = "eclipselink.batch", value = "o.lines.allocations") })
@NamedQuery(name = "orders.joined", query = "SELECT o FROM PurchaseOrder o ORDER BY o.id",
            hints = {
                    @QueryHint(name = "eclipselink.join-fetch", value = "o.customer"),
                    @QueryHint(name = "eclipselink.left-join-fetch", value = "o.lines"),
                    @QueryHint(name = "eclipselink.left-join-fetch", value = "o.lines.allocations") })
public class PurchaseOrder {

    @Id
    private Long id;
    @Version
    private long version;
    @Enumerated(EnumType.STRING)
    private OrderStatus status = OrderStatus.NEW;
    @ManyToOne(fetch = FetchType.LAZY)
    private Customer customer;
    @OneToMany(mappedBy = "order", cascade = CascadeType.ALL, orphanRemoval = true)
    @OrderBy("id")
    @JsonManagedReference
    private List<OrderLine> lines = new ArrayList<>();

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public long getVersion() {
        return version;
    }

    public void setVersion(long version) {
        this.version = version;
    }

    public OrderStatus getStatus() {
        return status;
    }

    public void setStatus(OrderStatus status) {
        this.status = status;
    }

    public Customer getCustomer() {
        return customer;
    }

    public void setCustomer(Customer customer) {
        this.customer = customer;
    }

    public List<OrderLine> getLines() {
        return lines;
    }

    public void setLines(List<OrderLine> lines) {
        this.lines = lines;
    }
}
