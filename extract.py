import requests
import time
from url import API_URL




cursor = None
limit = 1000
page = 1 
max_pages = 3


def main(url,page,limit, cursor,max_pages):
    all_pages, cursor, all_cursor = extract_all(url,page,limit, cursor,max_pages)
    print("good work")
    return all_pages , cursor, all_cursor




def extract(url,limit, cursor):
    retry = 0
    while retry < 3:
        retry += 1
        try:
            response = requests.get(url,params={"after":cursor, "limit" :limit}, timeout=10)
            response.raise_for_status()
            result = response.json()
            cursor = response.headers.get("cb-after")
            return(result, cursor)
        

        except requests.exceptions.Timeout:
            if retry < 3:
                time.sleep(2)
            else:
                print("Timeout")
                raise
        except requests.exceptions.ConnectionError:
            if retry < 3:
                time.sleep(2)
            else:
                print("ConnectionError")
                raise
        print(f"retry num: {retry}")



def extract_all(url,page,limit, cursor, max_pages):
    data_list = []
    all_cursor = []
    while True:
        result, cursor = extract(url,limit, cursor)
        data_list.extend(result)
        all_cursor.append(cursor)
        if page == max_pages or not result or not cursor:
            break
        else:
            page += 1
        
    return data_list , cursor , all_cursor




if __name__ == "__main__":
    ids = set()
    items, cursor, all_cursor = main(API_URL, page, limit, cursor, max_pages)

    for item in items:
        ids.add(item["trade_id"])

    print(f"Number of trades: {len(items)}")
    print(f"Number of unique trade IDs: {len(ids)}")
    print(f"Number of cursors received: {len(all_cursor)}")
    print(f"Last cursor: {cursor}")