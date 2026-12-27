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


def extract_incremental(url, limit, watermark, max_pages=100):
    if not 1 <= limit <= 1000:
        raise ValueError("Invalid page limit")

    if watermark <= 0 or max_pages <= 0:
        raise ValueError("Invalid extraction parameters")

    items = []
    seen_cursors = set()
    cursor = None
    previous_id = None

    for page_number in range(1, max_pages + 1):
        result, next_cursor = extract(url, limit, cursor)

        if not isinstance(result, list) or not result:
            raise RuntimeError("Watermark not reached")

        for item in result:
            trade_id = item.get("trade_id")

            if type(trade_id) is not int or trade_id <= 0:
                raise ValueError("Invalid trade ID")

            if previous_id is not None and trade_id >= previous_id:
                raise RuntimeError("Unexpected trade ordering")

            previous_id = trade_id

            if trade_id == watermark:
                new_watermark = items[0]["trade_id"] if items else watermark
                return items, new_watermark, page_number

            if trade_id < watermark:
                raise RuntimeError("Saved watermark was skipped")

            items.append(item)

        if not next_cursor or next_cursor in seen_cursors:
            raise RuntimeError("Invalid or repeated cursor")

        seen_cursors.add(next_cursor)
        cursor = next_cursor

    raise RuntimeError("Page limit reached before watermark")


def extract_trade_range(
    url, start_id, end_id, limit=1000, max_pages=100
):
    if start_id <= 0 or end_id < start_id:
        raise ValueError("Invalid trade range")

    if not 1 <= limit <= 1000 or max_pages <= 0:
        raise ValueError("Invalid extraction parameters")

    items = []
    cursor = str(end_id + 1)
    seen_cursors = {cursor}
    expected_id = end_id

    for page_number in range(1, max_pages + 1):
        result, next_cursor = extract(url, limit, cursor)

        if not isinstance(result, list) or not result:
            raise RuntimeError("Historical range not completed")

        for item in result:
            trade_id = item.get("trade_id")

            if type(trade_id) is not int or trade_id != expected_id:
                raise RuntimeError(
                    f"Expected trade {expected_id}, received {trade_id}"
                )

            items.append(item)

            if trade_id == start_id:
                return items, page_number

            expected_id -= 1

        if not next_cursor or next_cursor in seen_cursors:
            raise RuntimeError("Invalid or repeated cursor")

        seen_cursors.add(next_cursor)
        cursor = next_cursor

    raise RuntimeError("Page limit reached before completing range")



def extract_next_window(
    url, limit, watermark, max_pages=100, max_trades=30000
):
    if not 1 <= limit <= 1000:
        raise ValueError("Invalid page limit")

    if watermark <= 0 or max_pages <= 0 or max_trades <= 0:
        raise ValueError("Invalid extraction parameters")

    window_size = min(max_trades, limit * max_pages - 1)

    if window_size <= 0:
        raise ValueError("Invalid window size")

    latest_items, _ = extract(url, 1, None)

    if not isinstance(latest_items, list) or len(latest_items) != 1:
        raise RuntimeError("Unable to determine latest trade")

    latest_id = latest_items[0].get("trade_id")

    if type(latest_id) is not int or latest_id <= 0:
        raise ValueError("Invalid latest trade ID")

    if latest_id < watermark:
        raise RuntimeError("Latest trade is behind watermark")

    backlog = latest_id - watermark

    print("Latest observed trade:", latest_id)
    print("ID difference:", backlog)

    if backlog == 0:
        return [], watermark, 1

    if backlog > window_size:
        start_id = watermark + 1
        end_id = watermark + window_size

        print("Extraction mode: bounded catch-up")
        print("Catch-up range:", start_id, end_id)

        items, pages = extract_trade_range(
            url, start_id, end_id, limit, max_pages
        )

        return items, end_id, pages + 1

    print("Extraction mode: incremental")

    items, proposed_watermark, pages = extract_incremental(
        url, limit, watermark, max_pages
    )

    if len(items) != proposed_watermark - watermark:
        raise RuntimeError("Missing trade IDs in incremental range")

    if len(items) > window_size:
        raise RuntimeError("Extraction window exceeded")

    return items, proposed_watermark, pages + 1



if __name__ == "__main__":
    ids = set()
    items, cursor, all_cursor = main(API_URL, page, limit, cursor, max_pages)

    for item in items:
        ids.add(item["trade_id"])

    print(f"Number of trades: {len(items)}")
    print(f"Number of unique trade IDs: {len(ids)}")
    print(f"Number of cursors received: {len(all_cursor)}")
    print(f"Last cursor: {cursor}")