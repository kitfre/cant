"""Min-heaps. Selection and merge materialize their inputs in Monty."""


def _sink(heap, i):
    while 2 * i + 1 < len(heap):
        child = 2 * i + 1
        if child + 1 < len(heap) and heap[child + 1] < heap[child]:
            child += 1
        if not heap[child] < heap[i]:
            break
        heap[i], heap[child] = heap[child], heap[i]
        i = child


def heapify(x):
    for i in range(len(x) // 2 - 1, -1, -1):
        _sink(x, i)


def heappush(heap, item):
    i = len(heap)
    heap.append(item)
    while i:
        parent = (i - 1) // 2
        if not item < heap[parent]:
            break
        heap[i], heap[parent] = heap[parent], item
        i = parent


def heapreplace(heap, item):
    first = heap[0]
    heap[0] = item
    _sink(heap, 0)
    return first


def heappop(heap):
    last = heap.pop()
    return heapreplace(heap, last) if heap else last


def heappushpop(heap, item):
    if heap and heap[0] < item:
        return heapreplace(heap, item)
    return item


def nsmallest(n, iterable, key=None):
    return sorted(iterable, key=key)[:n] if n > 0 else []


def nlargest(n, iterable, key=None):
    return sorted(iterable, key=key, reverse=True)[:n] if n > 0 else []


def merge(*iterables, key=None, reverse=False):
    return sorted([x for seq in iterables for x in seq], key=key, reverse=reverse)
