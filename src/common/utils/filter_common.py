def filter_fields(data, fields):
    return [
        {key: item[key] for key in fields if key in item}
        for item in data
    ]