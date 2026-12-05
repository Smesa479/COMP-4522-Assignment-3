# How to run:  python3 mapreduce.py
# transactions.csv must be in the same folder

import csv

# Reads the data
def readRows(filename):

    rows = []

    f = open(filename, newline = "")
    reader = csv.reader(f)

    # next() gives the next item from an iterator, one at a time
    # (W3Schools, "Python next() Function", https://www.w3schools.com/python/ref_func_next.asp).
    # csv.reader is an iterator over the rows of the file, so this first call returns
    # the header row (the column names). We don't store it, which skips it.
    # The for loop below then starts at the first real transaction, so the mappers
    # never get the header (float("price") would crash the program).
    next(reader)  # skip the header line
    for row in reader:
        rows.append(row)
    f.close()
    return rows

# Column positions in transactions.csv

PRODUCT_ID = 2
PRICE = 4
QUANTITY = 5
REGION = 7

#Map
# Mapper for Task A: emit (region, sale amount)
def map_region(row):
    saleAmount = float(row[PRICE]) * int(row[QUANTITY])
    return (row[REGION], saleAmount)


# Mapper for Task B: emit (product_id, sale amount)
def map_product(row):
    saleAmount = float(row[PRICE]) * int(row[QUANTITY])
    return (int(row[PRODUCT_ID]), saleAmount)


# Shuffle
# Group the values by key: {key: [value, value, ...]}
def shuffle(pairs):

    groups = {}

    for pair in pairs:
        key = pair[0]
        value = pair[1]
        if key not in groups:
            groups[key] = []
        groups[key].append(value)
    return groups


# Reduce
# Add up all the values for one key
def reduce_sum(key, values):
    total = 0
    for value in values:
        total = total + value
    return (key, round(total, 2))


# Run one MapReduce job
def map_reduce(rows, mapper, reducer):

    # Map
    pairs = []
    for row in rows:
        pairs.append(mapper(row))

    # Shuffle
    groups = shuffle(pairs)

    # Reduce
    results = []
    for key in groups:
        results.append(reducer(key, groups[key]))
    return results


# Output
def save_and_print(filename, header, results):
    f = open(filename, "w", newline="")
    writer = csv.writer(f)
    writer.writerow(header)
    print(header[0] + "," + header[1])
    for result in results:
        amount = "%.2f" % result[1]
        writer.writerow([result[0], amount])
        print(str(result[0]) + "," + amount)
    f.close()


# Used for sorting: the first item of a pair (the key)
def get_key(pair):
    return pair[0]


# Used for sorting: the second item of a pair (the amount)
def get_amount(pair):
    return pair[1]


# Main program
rows = readRows("transactions.csv")

# Task A: total sales per region, sorted by region
print("Task A: Total sales per region")
regionTotals = map_reduce(rows, map_region, reduce_sum)
regionTotals.sort(key=get_key)
save_and_print("task_A_totalSalesPerRegion.csv", ["region", "totalSales"], regionTotals)
print()

# Task B: top 5 products by revenue, sorted by revenue (highest first)
print("Task B: Top 5 products by revenue")
productRevenue = map_reduce(rows, map_product, reduce_sum)
productRevenue.sort(key=get_amount, reverse=True)
top5 = productRevenue[:5]
save_and_print("task_B_top5ProductsByRevenue.csv", ["product id", "revenue"], top5)