def scan(root):
 files=list((root/'db-1/t-1/data').glob('*.qvp'))
 return dict(archives=len(files),partitions=len(set(p.name.split('-')[0] for p in files)))
