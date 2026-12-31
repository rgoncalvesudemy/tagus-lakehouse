select  
    usage_date,
    billing_origin_product,
    round(sum(usage_quantity), 2) as dbus
from system.billing.usage
where usage_date >= current_date() - INTERVAL 30 DAYS 
group by all
order by usage_date

