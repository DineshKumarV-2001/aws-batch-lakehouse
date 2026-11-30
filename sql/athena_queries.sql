# Top Selling Product Categories
SELECT category, net_sales
FROM category_performance
ORDER BY net_sales DESC;

# Top Customers 
SELECT firstname, lastname, total_spent, average_order_value
FROM customer_summary
ORDER BY total_spent DESC
LIMIT 10;



