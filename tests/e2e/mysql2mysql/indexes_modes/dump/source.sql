create table t_before (
    id int not null,
    val int not null,
    primary key (id),
    key idx_before (val)
) engine=innodb default charset=utf8;

create table t_after (
    id int not null,
    val int not null,
    primary key (id),
    key idx_after (val)
) engine=innodb default charset=utf8;

create table t_never (
    id int not null,
    val int not null,
    primary key (id),
    key idx_never (val)
) engine=innodb default charset=utf8;

insert into t_before values (1, 10), (2, 20);
insert into t_after values (1, 10), (2, 20);
insert into t_never values (1, 10), (2, 20);

create table v3_segment (
    id int not null auto_increment,
    default_flag int not null default 0,
    unique key v3_segment_U (id),
    key default_flag (default_flag)
) engine=innodb default charset=utf8;

create table subscriber (
    id bigint not null,
    primary key (id)
) engine=innodb default charset=utf8;

create table er_iap_appstore_transaction (
    id bigint not null auto_increment,
    transaction_id bigint not null,
    subscriber_id bigint not null,
    primary key (id),
    unique key er_iap_appstore_transaction_FI_2 (transaction_id),
    key er_iap_appstore_transaction_FI_1 (subscriber_id),
    constraint er_iap_appstore_transaction_FK_1 foreign key (subscriber_id)
        references subscriber (id) on update cascade
) engine=innodb default charset=utf8;

create table er_iap_appstore_subscription (
    id int not null auto_increment,
    subscriber_id bigint not null,
    transaction_id bigint not null,
    primary key (id),
    unique key er_iap_appstore_transaction_FI_1 (transaction_id),
    key er_iap_subscription_FI_1 (subscriber_id),
    constraint er_iap_appstore_subscription_FK_1 foreign key (subscriber_id)
        references subscriber (id) on update cascade,
    constraint er_iap_appstore_subscription_FK_2 foreign key (transaction_id)
        references er_iap_appstore_transaction (transaction_id) on update cascade
) engine=innodb default charset=utf8;

create table t_trigger (
    id int not null,
    val int not null,
    primary key (id),
    key idx_trigger_val (val)
) engine=innodb default charset=utf8;

create table fk_same_name_parent (
    id int not null,
    primary key (id)
) engine=innodb default charset=utf8;

create table fk_same_name_child (
    id int not null,
    parent_id int not null,
    payload int not null,
    primary key (id),
    key fk_same_name (parent_id),
    key idx_payload (payload),
    constraint fk_same_name foreign key (parent_id) references fk_same_name_parent (id)
) engine=innodb default charset=utf8;

delimiter ;;
create trigger tr_t_trigger_after_insert after insert on t_trigger for each row begin
    update t_trigger set val = val where id = new.id;
end;;
delimiter ;
