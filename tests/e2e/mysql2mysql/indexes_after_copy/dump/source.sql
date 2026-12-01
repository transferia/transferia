create table orders (
    id bigint(20) unsigned not null auto_increment,
    user_id bigint(20) unsigned not null,
    order_no varchar(64) not null,
    amount decimal(10,2) default null,
    created_at datetime default null,
    primary key (id),
    unique key uq_order_no (order_no),
    key idx_user_id (user_id),
    key idx_created_at (created_at)
) engine=InnoDB default charset=utf8mb4;

insert into orders (user_id, order_no, amount, created_at) values
    (1, 'no-1', 10.50, '2024-01-01 10:00:00'),
    (2, 'no-2', 20.00, '2024-01-02 11:00:00'),
    (1, 'no-3', 30.75, '2024-01-03 12:00:00');
