import csv, random
from datetime import date, timedelta
random.seed(42)
catalog = {
 "Electronics": [("Smartphone",18000),("Laptop",52000),("Headphones",2500),("Smartwatch",6500),("Tablet",24000)],
 "Groceries":   [("Basmati Rice 5kg",650),("Cooking Oil 5L",900),("Tea Powder 1kg",450),("Sugar 5kg",250)],
 "Clothing":    [("Jeans",1800),("T-Shirt",600),("Jacket",3200),("Kurta",1400)],
 "Home & Kitchen":[("Mixer Grinder",3800),("Pressure Cooker",1900),("Water Bottle",350),("Bedsheet Set",1600)],
}
stores = ["Delhi","Mumbai","Bengaluru","Chennai","Kolkata","Faridabad"]
rows=[]
for i in range(1,301):
    cat=random.choice(list(catalog)); name,price=random.choice(catalog[cat])
    qty=random.randint(1,8) if cat!="Electronics" else random.randint(1,4)
    d=date(2026,1,1)+timedelta(days=random.randint(0,320))
    rows.append([f"T{i:04d}",name,cat,random.choice(stores),qty,price,d.isoformat()])
# inject a few missing / invalid values to demonstrate data-quality checks
rows[10][3]=""; rows[45][4]=""; rows[78][5]="-1"; rows[120][1]=""; rows[200][4]="0"
with open("sales_data.csv","w",newline="") as f:
    w=csv.writer(f, lineterminator="\n"); w.writerow(["TransactionID","ProductName","Category","StoreLocation","QuantitySold","UnitPrice","TransactionDate"]); w.writerows(rows)
