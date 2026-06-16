from sqlalchemy import Column, String, Numeric, DateTime, ForeignKey, Index, text, DDL, event
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import relationship
from app.database import Base

class Customer(Base):
    __tablename__ = 'customers'
    
    id = Column(UUID(as_uuid=True), primary_key=True, server_default=text("uuidv7()"))
    name = Column(String(255), nullable=False)
    email = Column(String(255), unique=True, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=text("NOW()"))
    
    orders = relationship("Order", back_populates="customer", cascade="all, delete-orphan")


class Order(Base):
    __tablename__ = 'orders'
    
    id = Column(UUID(as_uuid=True), primary_key=True, server_default=text("uuidv7()"))
    customer_id = Column(UUID(as_uuid=True), ForeignKey('customers.id', ondelete='CASCADE'), nullable=False)
    amount = Column(Numeric(12, 2), nullable=False)
    status = Column(String(50), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=text("NOW()"))
    
    customer = relationship("Customer", back_populates="orders")
    refunds = relationship("Refund", back_populates="order", cascade="all, delete-orphan")

    __table_args__ = (
        Index('idx_orders_customer_status_date', 'customer_id', 'status', 'created_at'),
        Index('idx_orders_analytics', 'created_at', postgresql_include=['amount', 'status']),
    )


class Refund(Base):
    __tablename__ = 'refunds'
    
    id = Column(UUID(as_uuid=True), primary_key=True, server_default=text("uuidv7()"))
    order_id = Column(UUID(as_uuid=True), ForeignKey('orders.id', ondelete='CASCADE'), nullable=False)
    amount = Column(Numeric(12, 2), nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=text("NOW()"))
    
    order = relationship("Order", back_populates="refunds")

    __table_args__ = (
        Index('idx_refunds_analytics', 'created_at', postgresql_include=['amount']),
        Index('idx_refunds_order_id', 'order_id'),
    )

