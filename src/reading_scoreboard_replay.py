import os
from typing import Tuple

os.environ["KMP_DUPLICATE_LIB_OK"] = "TRUE"
import cv2
import psycopg2
import easyocr
import pyautogui
pyautogui.FAILSAFE = True
import time
import numpy as np
import csv
import CropPositions
import finialise_event_log
import HeroAccumulator
import LoadTemplates
import MatchTemplates
import time_model_training
from WindowCapture import WindowCapture
from settings import scale_xy, get_resolution, get_colours
import ReadText
import torch
from config import API_KEY, resource_path, output_path
import threading
from request import api_request
import colours

# Initialize hardware-accelerated desktop capture and deep-learning OCR dependencies
#camera = bettercam.create(output_color="RGB")
camera = WindowCapture(window_name="Overwatch", output_color="RGB")
reader = easyocr.Reader(["en"], gpu=False)

left_team_colour, right_team_colour = get_colours()

"""conn = psycopg2.connect(host="localhost", port=5432, dbname="experiment_ow_stats_elo", user="postgres", password="pass")
cur = conn.cursor()"""

def update_status(state, message):
    if state is not None:
        state.status_changed.emit(message)

def check_white_pixels(image: np.ndarray, positions: list[list[int]], y_offset: int) -> bool:
    """
    Checks specified points to see if specific UI elements are active.
    Used for perks and ultimates.
    """
    return any((image[y + y_offset, x] > 250).all() for x, y in positions)

def get_pixel(image: np.ndarray, position: list[int]) -> int:
    x, y = position
    return image[y, x]

def crop(image: np.ndarray, box: list[int], y_offset: int) -> np.ndarray:
    """
    Extracts a region from an image using [x_start, x_end, y_start, y_end] box limits.
    """
    x1, x2, y1, y2 = box
    y1, y2 = y1 + y_offset, y2 + y_offset
    return image[y1:y2, x1:x2]

def get_team(numb: int) -> str:
    """
    Maps player index numbers (0-9) to their respective teams (0-4: Blue, 5-9: Red).
    """
    return "blue" if numb < 5 else "red"

def get_team_players(team_id: int) -> dict[int, str]:
    players = {}
    url = f"https://owtv.gg/api/team-membership"
    response = api_request(
        method="get",
        url=url,
        headers={"X-API-Key": API_KEY,},
        params=[
            ("where[team.id][equals]", team_id),
            ("where[departedDate][exists]", "false"),
            ("where[or][0][job][equals]", "player"),
            ("where[or][1][job][equals]", "substitute"),
            ("limit", "100"),
        ],
    )
    response.raise_for_status()
    data = response.json()
    for player in data["docs"]:
        players[player["person"]["id"]] = player["person"]["alias"]

    return players

def get_layout(scoreboard_frame: np.ndarray, y_offset: int) -> CropPositions.PerkLayout:
    if check_white_pixels(scoreboard_frame, CropPositions.major_perk_positions, y_offset=y_offset):
        layout = CropPositions.layouts["major"]
    elif check_white_pixels(scoreboard_frame, CropPositions.minor_perk_positions, y_offset=y_offset):
        layout = CropPositions.layouts["minor"]
    else:
        layout = CropPositions.layouts["none"]
    return layout

def get_team_scores(frame: np.ndarray, colour_frame:np.ndarray, current_time: int, game_mode: str, blue_points_captured: int,
                    red_points_captured: int, blue_distance: float, red_distance: float, in_control: str|None, current_point: str|None,
                    event_log: list, previous_capture_time: int, score_templates, distance_templates, point_templetes, team_names) -> Tuple[int, int, float, float, str|None, str|None, list, int]:
    first_team_name, second_team_name = team_names
    if (game_mode == "escort") or (game_mode == "hybrid"):
        point_crop = CropPositions.escort["points"]
        distance_crop = CropPositions.escort["distance"]
        if (get_pixel(colour_frame, CropPositions.escort["overtime_layout_check"]) == colours.OVERTIME_ORANGE).all():
            distance_crop = CropPositions.escort["overtime_distance"]
            blue_team_score = blue_points_captured
            red_team_score = red_points_captured
            blue_capture_distance = MatchTemplates.read_stat(crop(frame, distance_crop["blue_distance"], 0), distance_templates)
            red_capture_distance = MatchTemplates.read_stat(crop(frame, distance_crop["red_distance"], 0), distance_templates)
        else:
            blue_team_score, red_team_score = MatchTemplates.get_escort_score(frame, point_crop, score_templates)
            blue_capture_distance = MatchTemplates.read_stat(crop(frame, distance_crop["blue_distance"], 0), distance_templates)
            red_capture_distance = MatchTemplates.read_stat(crop(frame, distance_crop["red_distance"], 0), distance_templates)

        # Separate whole metres from decimal
        if blue_capture_distance != "":
            blue_capture_distance = float(blue_capture_distance[:-2] + "." + blue_capture_distance[-2:])
        else:
            blue_capture_distance = blue_distance
        if red_capture_distance != "":
            red_capture_distance = float(red_capture_distance[:-2] + "." + red_capture_distance[-2:])
        else:
            red_capture_distance = red_distance

        """if (blue_capture_distance == 0.1 and red_capture_distance == 0.1) or (blue_capture_distance == 0.0 and red_capture_distance == 0.1):
            blue_capture_distance, red_capture_distance = blue_distance, red_distance"""
        if (blue_points_captured < blue_team_score) and (blue_team_score - blue_points_captured == 1):
            log = f"[{current_time}], {first_team_name} captured point {blue_team_score}"
            event_log.append(log)
            #print(f"Blue team captured point {blue_team_score} at {current_time}")
            blue_points_captured = blue_team_score
        if (red_points_captured < red_team_score) and (red_team_score - red_points_captured == 1):
            log = f"[{current_time}], {second_team_name} captured point {red_team_score}"
            event_log.append(log)
            #print(f"Red team captured point {red_team_score} at {current_time}")
            red_points_captured = red_team_score
        return int(blue_points_captured), int(red_points_captured), blue_capture_distance, red_capture_distance, in_control, current_point, event_log, previous_capture_time

    elif game_mode == "control":
        # Setting default values
        score_layout = CropPositions.control["in_game"]
        percentage_layout = CropPositions.control["percentage"]
        team_in_control_check = CropPositions.control["in_game_control_check"]

        # Indicates between rounds or round has started but objective hasn't unlocked yet
        if ((get_pixel(colour_frame, CropPositions.control["pre_point_layout_check"][0]) == left_team_colour).all() and
           (get_pixel(colour_frame, CropPositions.control["pre_point_layout_check"][1]) == right_team_colour).all()):
            in_control = None
            current_point = None
            return blue_points_captured, red_points_captured, 0, 0, in_control, current_point, event_log, previous_capture_time

        # Indicates that overtime is active
        if (get_pixel(colour_frame, CropPositions.control["overtime_layout_check"]) == colours.OVERTIME_ORANGE).all():
            percentage_layout = CropPositions.control["overtime_percentage"]
            team_in_control_check = CropPositions.control["overtime_control_check"]

        # Blue team is in control
        if ((get_pixel(colour_frame, team_in_control_check[0]) == colours.WHITE).all() and
            (get_pixel(colour_frame, team_in_control_check[1]) == right_team_colour).all() and
            (in_control != "blue")):
                blue_new_distance, red_new_distance = MatchTemplates.get_control_percentage(img=colour_frame,
                                                                                            crop_positions=percentage_layout,
                                                                                            templates=distance_templates,
                                                                                            targets=[colours.WHITE, right_team_colour])
                if (blue_new_distance == "" or red_new_distance == "") or (abs((current_time - previous_capture_time) / 1.2 - (int(red_new_distance) - int(red_distance))) > 2):
                    return blue_points_captured, red_points_captured, blue_distance, red_distance, in_control, current_point, event_log, previous_capture_time
                log = f"[{current_time}], {first_team_name} captured point {current_point}, {first_team_name} {blue_distance}% - {red_new_distance}% {second_team_name}"
                event_log.append(log)
                #print(f"Blue team has captured the objective at {current_time}")
                #print(f"Blue capture progress: {blue_distance}, Red capture progress: {red_new_distance}")
                in_control = "blue"
                return blue_points_captured, red_points_captured, blue_distance, red_new_distance, in_control, current_point, event_log, current_time

        # Red team is in control
        elif ((get_pixel(colour_frame, team_in_control_check[0]) == left_team_colour).all() and
              (get_pixel(colour_frame, team_in_control_check[1]) == colours.WHITE).all() and
              (in_control != "red")):
                blue_new_distance, red_new_distance = MatchTemplates.get_control_percentage(img=colour_frame,
                                                                                            crop_positions=percentage_layout,
                                                                                            templates=distance_templates,
                                                                                            targets=[left_team_colour, colours.WHITE])
                if (blue_new_distance == "" or red_new_distance == "") or (abs((current_time - previous_capture_time) / 1.2 - (int(blue_new_distance) - int(blue_distance))) > 2):
                    return blue_points_captured, red_points_captured, blue_distance, red_distance, in_control, current_point, event_log, previous_capture_time
                log = f"[{current_time}], {second_team_name} captured point {current_point}, {first_team_name} {blue_new_distance}% - {red_distance}% {second_team_name}"
                event_log.append(log)
                #print(f"Red team has captured the objective at {current_time}")
                #print(f"Blue capture progress: {blue_new_distance}, Red capture progress: {red_distance}")
                in_control = "red"
                return blue_points_captured, red_points_captured, blue_new_distance, red_distance, in_control, current_point, event_log, current_time

        # Neither team is in control
        # Triggered right after the point unlocks or at the end of the round before the UI changes to next round
        elif ((get_pixel(colour_frame, team_in_control_check[0]) == left_team_colour).all() and
           (get_pixel(colour_frame, team_in_control_check[1]) == right_team_colour).all()):
            blue_team_score, red_team_score = MatchTemplates.get_control_score(colour_frame, score_layout,
                                                                               score_templates,
                                                                               [left_team_colour, right_team_colour])
            blue_new_distance, red_new_distance = MatchTemplates.get_control_percentage(img=colour_frame,
                                                                                        crop_positions=percentage_layout,
                                                                                        templates=distance_templates,
                                                                                        targets=[left_team_colour, right_team_colour])
            if blue_new_distance == "" or red_new_distance == "":
                return blue_points_captured, red_points_captured, blue_distance, red_distance, in_control, current_point, event_log, previous_capture_time
            point = current_point
            if current_point is None:
                point = MatchTemplates.get_control_point(img=colour_frame, crop_positions=CropPositions.control["point_selection"], templates=point_templetes)
                if point is not None:
                    log = f"[{current_time}], Control point {point} unlocked"
                    event_log.append(log)
                    #print(f"Control point {point} unlocked")

            #if (blue_team_score - blue_points_captured == 1) or (red_team_score - red_points_captured == 1):
                #print(blue_team_score, red_team_score)

            if in_control == "blue":
                in_control = None
                log = f"[{current_time}], {first_team_name} won point {point}, {first_team_name} 100% - {red_new_distance}% {second_team_name}"
                event_log.append(log)
                #print(f"Blue team has won point {point}")
                return blue_team_score, red_team_score, 100, red_new_distance, in_control, point, event_log, current_time
            elif in_control == "red":
                in_control = None
                log = f"[{current_time}], {second_team_name} won point {point}, {first_team_name} {blue_new_distance}% - 100% {second_team_name}"
                event_log.append(log)
                #print(f"Red team has won point {point}")
                return blue_team_score, red_team_score, blue_new_distance, 100, in_control, point, event_log, current_time
            else:
                return blue_team_score, red_team_score, blue_new_distance, red_new_distance, in_control, point, event_log, current_time

    elif game_mode == "flashpoint":
        # Setting default values
        score_layout = CropPositions.flashpoint["in_game"]
        percentage_layout = CropPositions.flashpoint["percentage"]
        team_in_control_check = CropPositions.flashpoint["in_game_control_check"]

        # Indicates between rounds or round has started but objective hasn't unlocked yet
        if ((get_pixel(colour_frame, CropPositions.flashpoint["pre_point_layout_check"][0]) == left_team_colour).all() and
                (get_pixel(colour_frame, CropPositions.flashpoint["pre_point_layout_check"][1]) == right_team_colour).all()):
            if in_control is not None:
                score_layout = CropPositions.flashpoint["pre_point"]
                blue_team_score, red_team_score = MatchTemplates.get_control_score(colour_frame, score_layout,
                                                                                   score_templates,
                                                                                   [left_team_colour, right_team_colour])

                #if (blue_team_score - blue_points_captured == 1) or (red_team_score - red_points_captured == 1):
                    #print(blue_team_score, red_team_score)

                if in_control == "blue":
                    in_control = None
                    log = f"[{current_time}], {first_team_name} won Flashpoint {current_point}"
                    event_log.append(log)
                    #print(f"Blue team has won point {current_point}")
                    return blue_team_score, red_team_score, 100, red_distance, in_control, current_point, event_log, current_time
                elif in_control == "red":
                    in_control = None
                    log = f"[{current_time}], {second_team_name} won Flashpoint {current_point}"
                    event_log.append(log)
                    #print(f"Red team has won point {current_point}")
                    return blue_team_score, red_team_score, blue_distance, 100, in_control, current_point, event_log, current_time
            in_control = None
            current_point = None
            return blue_points_captured, red_points_captured, 0, 0, in_control, current_point, event_log, current_time

        # Indicates that overtime is active
        if (get_pixel(colour_frame, CropPositions.flashpoint["overtime_layout_check"]) == colours.OVERTIME_ORANGE).all():
            percentage_layout = CropPositions.flashpoint["overtime_percentage"]
            team_in_control_check = CropPositions.flashpoint["overtime_control_check"]

        # Blue team is in control
        if ((get_pixel(colour_frame, team_in_control_check[0]) == colours.WHITE).all() and
                (get_pixel(colour_frame, team_in_control_check[1]) == right_team_colour).all() and
                (in_control != "blue")):
            blue_new_distance, red_new_distance = MatchTemplates.get_control_percentage(img=colour_frame,
                                                                                        crop_positions=percentage_layout,
                                                                                        templates=distance_templates,
                                                                                        targets=[colours.WHITE, right_team_colour])
            if (blue_new_distance == "" or red_new_distance == "") or (abs((current_time - previous_capture_time) / 0.7 - (int(red_new_distance) - int(red_distance))) > 5):
                return blue_points_captured, red_points_captured, blue_distance, red_distance, in_control, current_point, event_log, previous_capture_time
            log = f"[{current_time}], {first_team_name} captured point {current_point}, {first_team_name} {blue_distance}% - {red_new_distance}% {second_team_name}"
            event_log.append(log)
            #print(f"Blue team has captured the objective at {current_time}")
            #print(f"Blue capture progress: {blue_distance}, Red capture progress: {red_new_distance}")
            in_control = "blue"
            return blue_points_captured, red_points_captured, blue_distance, red_new_distance, in_control, current_point, event_log, current_time

        # Red team is in control
        elif ((get_pixel(colour_frame, team_in_control_check[0]) == left_team_colour).all() and
              (get_pixel(colour_frame, team_in_control_check[1]) == colours.WHITE).all() and
              (in_control != "red")):
            blue_new_distance, red_new_distance = MatchTemplates.get_control_percentage(img=colour_frame,
                                                                                        crop_positions=percentage_layout,
                                                                                        templates=distance_templates,
                                                                                        targets=[left_team_colour, colours.WHITE])
            if (blue_new_distance == "" or red_new_distance == "") or (abs((current_time - previous_capture_time) / 0.7 - (int(red_new_distance) - int(red_distance))) > 5):
                return blue_points_captured, red_points_captured, blue_distance, red_distance, in_control, current_point, event_log, previous_capture_time
            log = f"[{current_time}], {second_team_name} captured point {current_point}, {first_team_name} {blue_new_distance}% - {red_distance}% {second_team_name}"
            event_log.append(log)
            #print(f"Red team has captured the objective at {current_time}")
            #print(f"Blue capture progress: {blue_new_distance}, Red capture progress: {red_distance}")
            in_control = "red"
            return blue_points_captured, red_points_captured, blue_new_distance, red_distance, in_control, current_point, event_log, current_time

        # Neither team is in control
        # Triggered right after the point unlocks or at the end of the round before the UI changes to next round
        elif ((get_pixel(colour_frame, team_in_control_check[0]) == left_team_colour).all() and
              (get_pixel(colour_frame, team_in_control_check[1]) == right_team_colour).all()):
            blue_team_score, red_team_score = MatchTemplates.get_control_score(img=colour_frame,
                                                                               crop_positions=score_layout,
                                                                               templates=score_templates,
                                                                               targets=[left_team_colour, right_team_colour])
            blue_new_distance, red_new_distance = MatchTemplates.get_control_percentage(img=colour_frame,
                                                                                        crop_positions=percentage_layout,
                                                                                        templates=distance_templates,
                                                                                        targets=[left_team_colour, right_team_colour])
            if blue_new_distance == "" or red_new_distance == "":
                return blue_points_captured, red_points_captured, blue_distance, red_distance, in_control, current_point, event_log, previous_capture_time
            point = current_point
            if current_point is None:
                point = MatchTemplates.get_control_point(img=colour_frame,
                                                         crop_positions=CropPositions.flashpoint["point_selection"],
                                                         templates=point_templetes)
                if point is not None:
                    log = f"[{current_time}], Flashpoint {point} unlocked"
                    event_log.append(log)
                    #print(f"Control point {point} unlocked")

            #if (blue_team_score - blue_points_captured == 1) or (red_team_score - red_points_captured == 1):
                #print(blue_team_score, red_team_score)

            if in_control == "blue":
                in_control = None
                log = f"[{current_time}], {first_team_name} won Flashpoint {point}"
                event_log.append(log)
                #print(f"Blue team has won point {point}")
                return blue_team_score, red_team_score, 100, red_new_distance, in_control, point, event_log, current_time
            elif in_control == "red":
                in_control = None
                log = f"[{current_time}], {second_team_name} won Flashpoint {point}"
                event_log.append(log)
                #print(f"Red team has won point {point}")
                return blue_team_score, red_team_score, blue_new_distance, 100, in_control, point, event_log, current_time
            else:
                return blue_team_score, red_team_score, blue_new_distance, red_new_distance, in_control, point, event_log, current_time

    elif game_mode == "push":
        distances = []
        crop_positions = CropPositions.push["in_game"]
        if (get_pixel(colour_frame, CropPositions.push["overtime_layout_check"]) == colours.OVERTIME_ORANGE).all():
            crop_positions = CropPositions.push["overtime"]
        if current_time <= 30:
            #print(0.0, 0.0)
            return 0, 0, 0.0, 0.0, in_control, current_point, event_log, current_time
        for i, value in enumerate(crop_positions.values()):
            cropped_img = crop(frame, value, 0)
            if i < 2:
                _, binary = cv2.threshold(cropped_img, 0, 255, cv2.THRESH_BINARY + cv2.THRESH_OTSU)
                number = MatchTemplates.read_number(image=binary, templates=score_templates)
            else:
                _, binary = cv2.threshold(cropped_img, 0, 255, cv2.THRESH_BINARY + cv2.THRESH_OTSU)
                number = MatchTemplates.read_number(image=binary, templates=distance_templates, threshold=0.8, iou_threshold=0.4)

            if number != "":
                distances.append(int(number))
            else:
                distances.append(0)
        blue_return = float(f"{distances[0]}.{distances[2]}")
        red_return = float(f"{distances[1]}.{distances[3]}")
        if (blue_return > blue_distance + 6) or (red_return > red_distance + 6):
            #print(blue_distance, red_distance)
            return 0, 0, blue_distance, red_distance, in_control, current_point, event_log, current_time
        if (blue_return < blue_distance) or (red_return < red_distance):
            #print(blue_distance, red_distance)
            return 0, 0, blue_distance, red_distance, in_control, current_point, event_log, current_time

        #print(blue_return, red_return)
        return 0, 0, blue_return, red_return, in_control, current_point, event_log, current_time

    return blue_points_captured, red_points_captured, blue_distance, red_distance, in_control, current_point, event_log, previous_capture_time


def end_score(current_time: int, game_mode: str, blue_points_captured: int, red_points_captured: int,
              blue_distance: float, red_distance: float, in_control: str|None, current_point: str|None, event_log: list,
              team_names, map_played_id, expected_scores) -> Tuple[int, int, float, float, list]:
    first_team_name, second_team_name = team_names
    if game_mode == "control":
        blue_expected_score, red_expected_score = expected_scores
        # If the end of the game has been captured by the default score logic we can skip this end score logic
        if (blue_expected_score == blue_points_captured) and (red_expected_score == red_points_captured):
            return blue_points_captured, red_points_captured, blue_distance, red_distance, event_log
        if in_control == "blue":
            blue_points_captured += 1
            blue_distance = 100
            log = f"[{current_time}], {first_team_name} won Control point {current_point}, {first_team_name} 100% - {red_distance}% {second_team_name}"
            event_log.append(log)
        else:
            red_points_captured += 1
            red_distance = 100
            log = f"[{current_time}], {second_team_name} won Control point {current_point}, {first_team_name} {blue_distance}% - 100% {second_team_name}"
            event_log.append(log)
        log = f"[{current_time + 1}], Game ended"
        event_log.append(log)
        return blue_points_captured, red_points_captured, blue_distance, red_distance, event_log

    elif game_mode == "flashpoint":
        blue_expected_score, red_expected_score = expected_scores
        # If the end of the game has been captured by the default score logic we can skip this end score logic
        if (blue_expected_score == blue_points_captured) and (red_expected_score == red_points_captured):
            return blue_points_captured, red_points_captured, blue_distance, red_distance, event_log
        if in_control == "blue":
            blue_points_captured += 1
            blue_distance = 100
            log = f"[{current_time}], {first_team_name} won Flashpoint {current_point}, {first_team_name} 100% - {red_distance}% {second_team_name}"
            event_log.append(log)
        else:
            red_points_captured += 1
            red_distance = 100
            log = f"[{current_time}], {second_team_name} won Flashpoint {current_point}, {first_team_name} {blue_distance}% - 100% {second_team_name}"
            event_log.append(log)
        log = f"[{current_time + 1}], Game ended"
        event_log.append(log)
        return blue_points_captured, red_points_captured, blue_distance, red_distance, event_log

    elif (game_mode == "escort") or (game_mode == "hybrid"):
        blue_expected_score, red_expected_score = expected_scores
        # If the end of the game has been captured by the default score logic we can skip this end score logic
        if (blue_expected_score == blue_points_captured) and (red_expected_score == red_points_captured):
            return blue_points_captured, red_points_captured, blue_distance, red_distance, event_log
        if in_control == "blue":
            if blue_expected_score - blue_points_captured == 1:  # Blue is attacking and should win the map
                log = f"[{current_time}, {first_team_name} has captured point {current_point}]"
                event_log.append(log)
                blue_distance = red_distance + 0.01
        elif in_control == "red":
            if red_expected_score - red_points_captured == 1:  # Red is attacking and should win the map
                log = f"[{current_time}, {second_team_name} has captured point {current_point}]"
                event_log.append(log)
                red_distance = blue_distance + 0.01
        # No event log logic is needed for teams that: 1) Are defending and hold the enemy team, 2) Are attacking and fail to capture objective
        # No event log logic is needed for a draw
        return blue_points_captured, red_points_captured, blue_distance, red_distance, event_log

    elif game_mode == "push": # No event log logic needed, just ensuring distance is correct
        blue_expected_distance, red_expected_distance = expected_scores
        # If the end of the game has been captured by the default score logic we can skip this end score logic
        if (blue_expected_distance == blue_distance) and (red_expected_distance == red_distance):
            return blue_points_captured, red_points_captured, blue_distance, red_distance, event_log
        blue_distance, red_distance = blue_expected_distance, red_expected_distance
        return blue_points_captured, red_points_captured, blue_distance, red_distance, event_log

    return blue_points_captured, red_points_captured, blue_distance, red_distance, event_log


def get_player_data(image: np.ndarray, current_time: int, player_acc: HeroAccumulator.HeroAccumulator,
                    current_layout: CropPositions.PerkLayout, hero_templates: list[dict[str, np.ndarray]],
                    stat_templates, iteration, final, event_log, minor_perk_templates, major_perk_templates, y_offset):
    """
    Extracts and updates statistics for a single player from the current video frame.
    Runs for every player on every captured frame.
    """
    # Match hero portrait to templates to find currently selected hero
    # If not certain, revert to current hero as found in HeroAccumulator
    hero_name, hero_score = MatchTemplates.get_hero_name(
        img_crop=crop(image=image, box=current_layout.hero_crop[iteration], y_offset=y_offset),
        templates=hero_templates)
    if hero_score < 0.5:
        hero_name = player_acc.get_current_hero()

    # Checking ultimate status by looking at specific pixel colour
    ult_charged = check_white_pixels(image=image, positions=[current_layout.ult_check[iteration]], y_offset=y_offset)
    """ult_charged = False
    if image[current_layout.ult_check[iteration][1] + y_offset,current_layout.ult_check[iteration][0]] > 250:
        ult_charged = True"""

    # Handling perk selection, with current_hero to reduce the number of templates to check
    minor_perk = None
    major_perk = None
    if current_layout.minor_perk_crop:
        maybe_minor_perk, minor_perk_score = MatchTemplates.get_perk(crop(image=image, box=current_layout.minor_perk_crop[iteration], y_offset=y_offset), minor_perk_templates[hero_name])
        if minor_perk_score > 0.5:
            minor_perk = maybe_minor_perk
    if current_layout.major_perk_crop:
        maybe_major_perk, major_perk_score = MatchTemplates.get_perk(crop(image=image, box=current_layout.major_perk_crop[iteration], y_offset=y_offset), major_perk_templates[hero_name])
        if major_perk_score > 0.5:
            major_perk = maybe_major_perk

    # Extracting numbers from the scoreboard
    numbers = {
        "eliminations": str(MatchTemplates.read_stat(img_crop=crop(image=image, box=current_layout.eliminations_crop[iteration], y_offset=y_offset), templates=stat_templates)),
        "assists": str(MatchTemplates.read_stat(img_crop=crop(image=image, box=current_layout.assists_crop[iteration], y_offset=y_offset), templates=stat_templates)),
        "deaths": str(MatchTemplates.read_stat(img_crop=crop(image=image, box=current_layout.deaths_crop[iteration], y_offset=y_offset), templates=stat_templates)),
        "damage": str(MatchTemplates.read_stat(img_crop=crop(image=image, box=current_layout.damage_crop[iteration], y_offset=y_offset), templates=stat_templates)),
        "healing": str(MatchTemplates.read_stat(img_crop=crop(image=image, box=current_layout.healing_crop[iteration], y_offset=y_offset), templates=stat_templates)),
        "mitigated": str(MatchTemplates.read_stat(img_crop=crop(image=image, box=current_layout.mitigated_crop[iteration], y_offset=y_offset), templates=stat_templates)),
    }

    # Fallback to previous values if matching returns empty results
    for key, value in numbers.items():
        if value == "":
            numbers[key] = player_acc.last_stats[key]
        else:
            if (key == "deaths") and (int(value) - player_acc.last_stats[key] == 1):
                log = f"[{current_time}], {player_acc.get_player_name()} died"
                event_log.append(log)
            numbers[key] = int(value)
            player_acc.last_stats[key] = numbers[key]

    # Initialise Snapshot object for this player on this timestep
    snap = HeroAccumulator.Snapshot(
            game_time=current_time,
            hero=hero_name,
            **numbers
    )

    # Only update the HeroAccumulator if the player has swapped heroes
    if hero_name != player_acc.get_current_hero():
        log = f"[{current_time}], {player_acc.get_player_name()} swapped from {player_acc.get_current_hero()} to {hero_name}"
        event_log.append(log)
        player_acc.ingest(snap=snap)
    if final:
        player_acc.ingest(snap=snap)

    return [hero_name, player_acc.get_player_id(), ult_charged, minor_perk, major_perk, *numbers.values()], event_log

def insert_hero_stats(conn, map_id, player_id, team_id, opp_id, hero_stats):
    """
    Inserts aggregated, hero-specific playtime metrics into the relational database store.
    """
    with conn.cursor() as cur:
        for hero, stats in hero_stats.items():
            # Resolve hero name labels to internal database primary identifiers
            cur.execute("""
                SELECT hero_id from heroes WHERE LOWER(REPLACE(REPLACE(REPLACE(hero_name, '.', ''), ':', ''), ' ', '_')) = %s;
            """, (hero, ))
            hero_id = cur.fetchone()[0]
            # Write finialised HeroAccumulators to database
            cur.execute("""
                INSERT INTO player_hero_map_stats (
                    player_id, map_played_id, team_id, opponent_id, hero_id, 
                    seconds_played, eliminations, assists, deaths, damage, healing, mitigated
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                """
            , (
                player_id, map_id, team_id, opp_id, hero_id, stats["seconds"],
                stats["eliminations"], stats["assists"], stats["deaths"],
                stats["damage"], stats["healing"], stats["mitigated"]
            ))
    conn.commit()

def get_replays():
    """
    Finds the data required to parse maps_played (match_maps) that haven't been parsed.
    Ensures there is a replay code available for the map and that the game version is correct.
    """
    url = f"https://owtv.gg/api/match-map"
    response = api_request(
        method="GET",
        url=url,
        headers={"X-API-Key": API_KEY,},
        params=[
            ("where[replayCode][exists]", "true"),
            ("where[match.version][equals]", "2.25.1.0.155284"),
            ("where[or][0][replayParsed][exists]", "false"),
            ("where[or][1][replayParsed][equals]", "retry"),
            ("where[blueTeam][exists]", "true"),
            ("where[redTeam][exists]", "true"),
            ("sort", "match.startDate,mapIndex"),
            ("limit", "1"),
        ],
    )
    response.raise_for_status()
    datas = response.json()

    if len(datas["docs"]) == 0:
        return []
    data = datas["docs"][0]

    if data["winningTeam"]:
        if data["winningTeam"]["id"] == data["blueTeam"]["id"]:
            if data["team1Score"] > data["team2Score"]:
                blue_score = data["team1Score"]
                red_score = data["team2Score"]
            else:
                red_score = data["team1Score"]
                blue_score = data["team2Score"]
        else:
            if data["team1Score"] > data["team2Score"]:
                red_score = data["team1Score"]
                blue_score = data["team2Score"]
            else:
                blue_score = data["team1Score"]
                red_score = data["team2Score"]
    else:
        blue_score = data["team1Score"]
        red_score = data["team2Score"]

    replay = [data["match"]["id"], data["id"], data["replayCode"], data["blueTeam"]["id"], data["redTeam"]["id"], blue_score, red_score,
                  data["map"]["mode"], data["map"]["name"], data["blueTeam"]["name"], data["redTeam"]["name"], data["playerStats"]["docs"],
              data["match"]["team1"]["id"], data["match"]["team2"]["id"]]
    return replay

def load_templates():
    # --- LOADING CORE TEMPLATES ---
    role_templates = LoadTemplates.load_role_templates()
    raw_hero_templates = LoadTemplates.load_hero_portrait_templates()
    hero_templates = {"blue": {}, "red": {}}
    for folder, templates in raw_hero_templates.items():
        parts = folder.split(" ")
        team, role = [part.lower().strip() for part in parts]
        hero_templates[team][role] = templates
    minor_perk_templates = LoadTemplates.load_minor_perk_templates()
    major_perk_templates = LoadTemplates.load_major_perk_templates()
    stats_templates = LoadTemplates.load_stat_templates()
    escort_score_templates = LoadTemplates.load_escort_score_templates()
    control_score_templates = LoadTemplates.load_control_score_templates()
    flashpoint_score_templates = LoadTemplates.load_flashpoint_score_templates()
    percentage_templates = LoadTemplates.load_percentage_templates()
    control_point_templates = LoadTemplates.load_control_point_templates()
    flashpoint_point_templates = LoadTemplates.load_flashpoint_point_templates()
    push_decimal_templetes = LoadTemplates.load_push_decimals()

    return role_templates, hero_templates, minor_perk_templates, major_perk_templates, stats_templates, escort_score_templates, control_score_templates, flashpoint_score_templates, percentage_templates, control_point_templates, flashpoint_point_templates, push_decimal_templetes

def run_reader(state=None):
    stop_event = state.stop_event if state is not None else threading.Event()
    suppress_stop = getattr(state, "suppress_stop", None) or threading.Event()
    # --- MAIN PROCESSING LOOP ---
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    model = time_model_training.TimerOCR()
    model.load_state_dict(torch.load(resource_path("assets/ReadTimeModel.pth"), map_location=torch.device("cpu")))
    model.to(device).eval()

    (role_templates, hero_templates, minor_perk_templates, major_perk_templates, stats_templates, escort_score_templates,
     control_score_templates, flashpoint_score_templates, percentage_templates, control_point_templates, flashpoint_point_templates,
     push_decimal_templetes) = load_templates()

    # Getting database name and ID for each hero, formatting the name to match the program
    url = f"https://owtv.gg/api/game-hero"
    response = api_request(
        method="GET",
        url=url,
        headers={"X-API-Key": API_KEY,},
        params=[
            ("limit", "100"),
        ],
    )
    response.raise_for_status()
    data = response.json()
    heroes = {}
    for hero in data["docs"]:
        # Replacing Unicode characters with UTF-8 characters
        if hero["name"] == "Torbj\u00f6rn":
            hero["name"] = "Torbjorn"
        if hero["name"] == "L\u00facio":
            hero["name"] = "Lucio"

        # Standardizing names
        hero["name"] = hero["name"].lower()
        hero["name"] = hero["name"].replace(" ", "_")
        hero["name"] = hero["name"].replace(".", "")
        hero["name"] = hero["name"].replace(":", "")

        heroes[hero["name"]] = hero["id"]

    response = api_request(
        method="GET",
        url=f"https://owtv.gg/api/hero-perk",
        headers={"X-API-Key": API_KEY,},
        params=[
            ("where[perkType][equals]", "minor"),
            ("limit", "200"),
        ]
    )
    response.raise_for_status()
    datas = response.json()
    minor_perks = datas["docs"]

    response = api_request(
        method="GET",
        url=f"https://owtv.gg/api/hero-perk",
        headers={"X-API-Key": API_KEY, },
        params=[
            ("where[perkType][equals]", "major"),
            ("limit", "200"),
        ]
    )
    response.raise_for_status()
    datas = response.json()
    major_perks = datas["docs"]

    while True:
        replay = get_replays()
        if len(replay) == 0:
            break
        if stop_event.wait(10):
            return
        if stop_event.is_set():
            return
        all_data = []
        previous_time = 0
        previous_scoreboard_frame = None
        previous_layout = CropPositions.layouts["none"]
        # Initialise accumulators for all 10 players
        player_accs = [HeroAccumulator.HeroAccumulator() for _ in range(10)]

        blue_players = get_team_players(replay[3])
        red_players = get_team_players(replay[4])

        first_team_name, second_team_name = replay[9], replay[10]
        team_names = [first_team_name, second_team_name]

        expected_scores = (replay[5], replay[6])

        # Automated UI interaction loop to import replay codes and handle errors
        x, y = scale_xy(1750, 335, True)
        pyautogui.moveTo(x, y)
        pyautogui.leftClick()
        time.sleep(1)
        pyautogui.write(replay[2])
        x, y = scale_xy(1040, 635)
        pyautogui.moveTo(x, y)
        pyautogui.leftClick()
        time.sleep(3)
        replay_check = np.array(pyautogui.screenshot())
        # Check for errors when importing replay
        x, y = scale_xy(1200, 460)
        if replay_check[y, x][0] > 100:
            # Replay code is wrong, or it already exists in this user's imported codes
            x, y = scale_xy(960, 615)
            pyautogui.moveTo(x, y)
            pyautogui.leftClick()
            response = api_request(
                method="patch",
                url=f"https://owtv.gg/api/match-map/{replay[1]}",
                headers={"X-API-Key": API_KEY, },
                json={"replayParsed": "retry"},
            )
            continue
        response = api_request(
            method="patch",
            url=f"https://owtv.gg/api/match-map/{replay[1]}",
            headers={"X-API-Key": API_KEY,},
            json={"replayParsed": "in-progress"},
        )
        #print(response)
        x, y = scale_xy(1025, 624)
        pyautogui.moveTo(x, y)
        pyautogui.leftClick()
        print(f"Going in! {replay[2]}")
        if state is not None:
            state.status_changed.emit("Loading replay...")
        stop_event.wait(15)
        if state is not None:
            state.status_changed.emit("Starting scoreboard reader...")
        game_running = True
        camera.start() # Start process to capture screenshots
        time.sleep(1)
        counter = 0

        if replay[7] == "control":
            score_templates = control_score_templates
            distance_templates = percentage_templates
            point_templates = control_point_templates
        elif replay[7] in ("escort", "hybrid"):
            score_templates = escort_score_templates
            distance_templates = stats_templates
            point_templates = None
        elif replay[7] == "flashpoint":
            score_templates = flashpoint_score_templates
            distance_templates = percentage_templates
            point_templates = flashpoint_point_templates
        else: # Push
            score_templates = percentage_templates
            distance_templates = push_decimal_templetes
            point_templates = None

        blue_team_points_captured = 0
        red_team_points_captured = 0
        blue_team_capture_distance = 0
        red_team_capture_distance = 0
        previous_capture_time = 0
        in_control = None
        current_point = None

        all_names = False

        event_log = []
        parse_error = False

        if state is not None:
            state.map_changed.emit(
                f"{first_team_name} vs {second_team_name}",
                replay[8]
            )
            state.time_changed.emit("--:--")
            state.status_changed.emit("Preparing map...")
        if state is not None:
            state.status_changed.emit("Reading scoreboard...")

        w, h, aspect_ratio = get_resolution()
        y_offset = 0
        if aspect_ratio == "16:10":
            y_offset = 60

        while game_running and not state.stop_event.is_set():
            game_frame = camera.get_latest_frame()
            height, width = game_frame.shape[:2]
            if (aspect_ratio == "16:9") and (width != 1920 and height != 1080):
                game_frame = cv2.resize(game_frame, (1920, 1080), interpolation=cv2.INTER_AREA)
            if (aspect_ratio == "16:10") and (width != 1920 and height != 1200):
                game_frame = cv2.resize(game_frame, (1920, 1200), interpolation=cv2.INTER_AREA)

            # Open scoreboard and wait for it to render fully before taking screenshot
            pyautogui.keyDown('tab')
            time.sleep(0.05)
            scoreboard_frame = camera.get_latest_frame()
            height, width = scoreboard_frame.shape[:2]
            if (aspect_ratio == "16:9") and (width != 1920 and height != 1080):
                scoreboard_frame = cv2.resize(scoreboard_frame, (1920, 1080), interpolation=cv2.INTER_AREA)
            if (aspect_ratio == "16:10") and (width != 1920 and height != 1200):
                scoreboard_frame = cv2.resize(scoreboard_frame, (1920, 1200), interpolation=cv2.INTER_AREA)
            pyautogui.keyUp('tab')

            # Handles buffering of the replay. If it is buffering we skip to the next frame.
            if (scoreboard_frame[170 + y_offset, 810] == 0).all():
                continue

            # FIRST FRAME INITIALIZATION: Resolve player names and look up database identity matches
            if (previous_scoreboard_frame is None) or (not all_names):
                gray_scoreboard = cv2.cvtColor(scoreboard_frame, cv2.COLOR_RGB2GRAY)
                for i in range(10):
                    team_players = blue_players if i < 5 else red_players
                    name_img = crop(image=gray_scoreboard, box=CropPositions.layouts["none"].name_crop[i], y_offset=y_offset)
                    player_id, player_name = ReadText.read_name(img_crop=name_img, players=team_players, reader=reader)
                    player_accs[i].set_player_id(player_id)
                    player_accs[i].set_player_name(player_name)
                player_ids = []
                for acc in player_accs:
                    player_ids.append(acc.get_player_id())
                if None in player_ids:
                    continue
                if len(set(player_ids)) != 10:
                    print("LESS THAN 10 PLAYERS")
                    parse_error = True
                    x = api_request(
                        method="patch",
                        url=f"https://owtv.gg/api/match-map/{replay[1]}",
                        headers={"X-API-Key": API_KEY,},
                        json={"replayParsed": "error-not-enough-players"}
                    )
                    #print(x)
                    break
                all_names = True

            # END-GAME RECOGNITION: Detect completely dark pixels where we would expect to see light, indicating end of game
            if (scoreboard_frame[170 + y_offset, 810] < 30).all():
                (blue_team_points_captured,
                red_team_points_captured,
                blue_team_capture_distance,
                red_team_capture_distance,
                event_log) = end_score(current_time=previous_time, game_mode=replay[7], blue_points_captured=blue_team_points_captured,
                              red_points_captured=red_team_points_captured, blue_distance=blue_team_capture_distance,
                              red_distance=red_team_capture_distance, in_control=in_control, current_point=current_point, event_log=event_log, map_played_id = replay[1], team_names=team_names, expected_scores=expected_scores)
                log = f"[{previous_time + 1}], Game Ended"
                event_log.append(log)
                log = f"Final Score: {first_team_name} {blue_team_points_captured} - {red_team_points_captured} {second_team_name}"
                event_log.append(log)
                log = f"Final Distance: {first_team_name} {blue_team_capture_distance} - {red_team_capture_distance} {second_team_name}"
                event_log.append(log)
                game_running = False
                if state is not None:
                    state.status_changed.emit("Map finished. Saving data...")
                for j, acc in enumerate(player_accs):
                    team = get_team(numb=j)
                    role = acc.get_role()
                    stats, event_log = get_player_data(image = previous_scoreboard_frame, current_time=previous_time, player_acc=acc,
                                                current_layout=previous_layout,hero_templates=hero_templates[team][role],
                                                stat_templates=stats_templates, iteration=j, final=True, event_log=event_log,
                                                minor_perk_templates=minor_perk_templates, major_perk_templates=major_perk_templates, y_offset=y_offset)
                    """database_interface.add_player_map_stats(map_id=replay[1], match_id=replay[0], player_id=acc.get_player_id(),
                                                                kills=int(stats[5]), deaths=int(stats[7]), assists=int(stats[6]),
                                                                damage=int(stats[8]), healing=int(stats[9]), mitigated=int(stats[10]))"""

                for k, acc in enumerate(player_accs):
                    team_id = replay[4] if k > 4 else replay[3]
                    opp_id = replay[4] if k < 5 else replay[3]
                    """insert_hero_stats(conn=conn, map_id=replay[1], player_id=acc.get_player_id(),
                                          team_id=team_id, opp_id=opp_id, hero_stats=acc.finalize())"""
                    for hero, stats in acc.finalize().items():
                        # Resolve hero name labels to internal database primary identifiers
                        hero_id = heroes[hero]
                        log = f"{acc.get_player_id()} - {hero_id}: {stats["seconds"]}, {stats["eliminations"]}, {stats["assists"]}, {stats["deaths"]}, {stats["damage"]}, {stats["healing"]}, {stats["mitigated"]}"
                        event_log.append(log)
            gray_game_frame = cv2.cvtColor(game_frame, cv2.COLOR_RGB2GRAY)
            gray_scoreboard = cv2.cvtColor(scoreboard_frame, cv2.COLOR_RGB2GRAY)
            # TIME PARSING: Use PyTorch model to track the match clock
            timer = time_model_training.predict(model=model, image_path=crop(image=scoreboard_frame,
                                                                                 box=CropPositions.time_crop, y_offset=0))
            mins = timer[0:2]
            secs = timer[2:4]
            if mins == "" or secs == "": # The model cannot resolve a time
                # Still need to check team scores. At end of game, team scores update while time doesn't show so we use previous_time
                (blue_team_points_captured,
                red_team_points_captured,
                blue_team_capture_distance,
                red_team_capture_distance,
                in_control, current_point, event_log, previous_capture_time) = get_team_scores(frame=gray_game_frame, colour_frame=game_frame, current_time=previous_time,
                                                   game_mode=replay[7], blue_points_captured=blue_team_points_captured,
                                                   red_points_captured=red_team_points_captured,
                                                   blue_distance=blue_team_capture_distance,
                                                   red_distance=red_team_capture_distance, in_control=in_control, current_point=current_point, event_log=event_log,
                                                   previous_capture_time=previous_capture_time, score_templates=score_templates, distance_templates=distance_templates, point_templetes=point_templates, team_names=team_names)
                continue
            else:
                match_time = (int(mins) * 60) + int(secs) # Convert time to seconds
                if state is not None:
                    state.time_changed.emit(f"{mins}:{secs}")
            # Get the number of points captured by each team
            (blue_team_points_captured,
            red_team_points_captured,
            blue_team_capture_distance,
            red_team_capture_distance,
            in_control, current_point, event_log, previous_capture_time) = get_team_scores(frame=gray_game_frame, colour_frame=game_frame, current_time=match_time,
                                               game_mode=replay[7], blue_points_captured=blue_team_points_captured,
                                               red_points_captured=red_team_points_captured,
                                               blue_distance=blue_team_capture_distance,
                                               red_distance=red_team_capture_distance, in_control=in_control, current_point=current_point, event_log=event_log,
                                               previous_capture_time=previous_capture_time, score_templates=score_templates, distance_templates=distance_templates, point_templetes=point_templates, team_names=team_names)
            # LAYOUT DETECTION: Check perk positions to select the correct crops to use
            layout = get_layout(scoreboard_frame=scoreboard_frame, y_offset=y_offset)

            temp_data = [match_time]
            for i, acc in enumerate(player_accs):
                team = get_team(numb=i)
                # Resolve role on initial scoreboard frame
                role, score = MatchTemplates.get_role(crop(image=gray_scoreboard, box=layout.role_check[i], y_offset=y_offset),
                                                            templates=role_templates[team])
                if (score > 0.5) and (role != acc.get_role()):
                    acc.set_role(role)

                # Error handling incase player doesn't select hero by the time tracking starts
                if role != "none":
                    stats, event_log = get_player_data(image=gray_scoreboard, current_time=match_time, player_acc=acc,
                                                current_layout=layout, hero_templates=hero_templates[team][role],
                                                stat_templates=stats_templates, iteration=i, final=False, event_log=event_log,
                                                minor_perk_templates=minor_perk_templates, major_perk_templates=major_perk_templates, y_offset=y_offset)
                else:
                    stats = [None, acc.get_player_id(), False, None, None, 0, 0, 0, 0, 0, 0]
                # Collating data to insert into CSV
                temp_data.append(stats)
                all_data.append([match_time] + stats)
                counter += 1

            previous_scoreboard_frame = gray_scoreboard
            previous_colour_frame = game_frame
            previous_time = match_time
            previous_layout = layout
            #print(temp_data)

        camera.stop()

        if parse_error:
            pyautogui.press("esc")
            pyautogui.moveTo(1075, 650)
            pyautogui.leftClick()

        if not state.stop_event.is_set() and not parse_error:
            state.status_changed.emit("Uploading map data: DO NOT STOP THE PROGRAM NOW.")
            # Finishing matches in the database
            # Selecting winning team, updating elo, etc.
            """if replay[0] != next_replay[0]:
                    database_interface.complete_match(match_id=replay[0], team_ids=[replay[3], replay[4]])"""

            # --- SAVE MAP DATA ---
            csv_path = output_path(f'Game CSVs/{first_team_name} vs {second_team_name} --- match_id-{replay[0]}, map_played_id-{replay[1]}.csv')
            os.makedirs(os.path.dirname(csv_path), exist_ok=True)
            with open(csv_path, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow(['time', 'hero', 'player_id', 'ult_charged', 'minor_perk', 'major_perk', 'eliminations', 'assists', 'deaths', 'damage', 'healing', 'mitigated'])
                writer.writerows(all_data)

            event_log_path = output_path(f'Game Logs/{first_team_name} vs {second_team_name} --- match_id-{replay[0]}, map_played_id-{replay[1]}.txt')
            os.makedirs(os.path.dirname(event_log_path), exist_ok=True)
            with open(event_log_path, 'w') as f:
                for line in event_log:
                    f.write(f"{line}\n")

            players = {}
            for acc in player_accs:
                player_id = acc.get_player_id()
                player_name = acc.get_player_name()
                players[player_id] = player_name

            player_hero_summary, parsed_event_log = finialise_event_log.main(csv_path=csv_path, event_log_path=event_log_path,
                                                                             left_team_name=first_team_name, right_team_name=second_team_name,
                                                                             left_team_id=replay[3], right_team_id=replay[4],
                                                                             map_type=replay[7], players=players, heroes=heroes,
                                                                             match_map_id=replay[1], team1_id=replay[12], team2_id=replay[13],
                                                                             player_accs=player_accs, minor_perks=minor_perks, major_perks=major_perks)
            player_map_stats = replay[11]

            player_hero_map_stats_url = "https://owtv.gg/api/player-map-stats-hero"
            for acc in player_accs:
                for hero, stats in acc.finalize().items():
                    hero_id = heroes[hero]
                    for log in player_hero_summary:
                        if (log["hero_id"] == hero_id) and (log["player_id"] == acc.get_player_id()):
                            for player in player_map_stats:
                                if player["person"] == acc.get_player_id():
                                    player_map_stat_hero = {"playerMapStats": player["id"], "hero":hero_id, "playtime": stats["seconds"],
                                                            "totalElims": stats["eliminations"], "totalAssists": stats["assists"], "totalDeaths": stats["deaths"],
                                                            "totalDmg": stats["damage"], "totalHeal": stats["healing"], "totalMit": stats["mitigated"],
                                                            "fightsTotal": log["fight_starts"], "totalUltsUsed": log["ults_used"], "totalUltChargeTime": log["total_charge_time"],
                                                            "minorPerks": log["minorPerks"], "majorPerks": log["majorPerks"]}

                                    response = api_request(
                                        method="post",
                                        url = player_hero_map_stats_url,
                                        headers = {"X-API-Key": API_KEY,},
                                        json = player_map_stat_hero,
                                    )
                                    #print(response)

            x = api_request(
                method="patch",
                url = f"https://owtv.gg/api/match-map/{replay[1]}",
                headers={"X-API-Key": API_KEY,},
                json = {"replayParsed": "complete", "eventLog": {"events": [e for e in parsed_event_log]}}
            )
            #print(x.content)

            # conn.commit()
            if state is not None:
                state.status_changed.emit("Map data saved.")
            pyautogui.press("esc") # Exit current replay and go back to career profile
            if state is not None:
                state.status_changed.emit("Loading next map...")
            if stop_event.wait(10):
                return

    if state is not None:
        state.status_changed.emit("All maps processed.")

if __name__ == "__main__":
    run_reader()