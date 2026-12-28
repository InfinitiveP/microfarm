import gc


def run(path, env):
    with open(path, "rb") as f:
        marks, pos, line_no, lines = [0], 0, 0, [0]
        for line in f:
            if line.startswith(b"# =====") and pos:
                marks.append(pos)
                lines.append(line_no)
            pos += len(line)
            line_no += 1
        marks.append(pos)
        for i, first_line in enumerate(lines):
            gc.collect()
            f.seek(marks[i])
            # Порожні рядки зберігають правильні номери рядків у повідомленнях.
            code = b"\n" * first_line + f.read(marks[i + 1] - marks[i])
            code = compile(code, path, "exec")
            gc.collect()
            exec(code, env)


run("app.py", globals())
